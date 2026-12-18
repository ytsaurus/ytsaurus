#include <yt/yt/ytlib/api/native/client.h>
#include <yt/yt/ytlib/api/native/config.h>
#include <yt/yt/ytlib/api/native/connection.h>

#include <yt/yt/ytlib/chunk_client/block.h>
#include <yt/yt/ytlib/chunk_client/chunk_reader_host.h>
#include <yt/yt/ytlib/chunk_client/chunk_reader_statistics.h>
#include <yt/yt/ytlib/chunk_client/chunk_replica_cache.h>
#include <yt/yt/ytlib/chunk_client/data_node_service_proxy.h>
#include <yt/yt/ytlib/chunk_client/helpers.h>
#include <yt/yt/ytlib/chunk_client/job_io_meter.h>
#include <yt/yt/ytlib/chunk_client/public.h>
#include <yt/yt/ytlib/chunk_client/replication_reader.h>

#include <yt/yt/ytlib/misc/memory_usage_tracker.h>

#include <yt/yt/ytlib/node_tracker_client/node_directory_synchronizer.h>
#include <yt/yt/ytlib/node_tracker_client/node_status_directory.h>

#include <yt/yt/ytlib/test_framework/test_connection.h>

#include <yt/yt/core/test_framework/framework.h>
#include <yt/yt/core/test_framework/test_proxy_service.h>
#include <yt/yt/core/actions/future.h>

#include <yt/yt/core/bus/public.h>
#include <yt/yt/core/bus/bus.h>
#include <yt/yt/core/bus/server.h>

#include <yt/yt/core/bus/tcp/config.h>
#include <yt/yt/core/bus/tcp/client.h>
#include <yt/yt/core/bus/tcp/server.h>

#include <yt/yt/core/concurrency/serialized_invoker.h>
#include <yt/yt/core/concurrency/thread_pool.h>

#include <yt/yt/core/misc/memory_usage_tracker.h>
#include <yt/yt/core/misc/random.h>
#include <yt/yt/core/misc/fs.h>

#include <yt/yt/core/rpc/bus/channel.h>
#include <yt/yt/core/rpc/bus/server.h>

#include <yt/yt/core/rpc/client.h>
#include <yt/yt/core/rpc/retrying_channel.h>
#include <yt/yt/core/rpc/caching_channel_factory.h>
#include <yt/yt/core/rpc/static_channel_factory.h>
#include <yt/yt/core/rpc/server.h>
#include <yt/yt/core/rpc/local_server.h>
#include <yt/yt/core/rpc/local_channel.h>
#include <yt/yt/core/rpc/service_detail.h>

namespace NYT::NChunkClient {

using namespace NConcurrency;
using namespace NRpc;
using namespace NNodeTrackerClient;

using NYT::ToProto;
using NYT::FromProto;

namespace {

////////////////////////////////////////////////////////////////////////////////

class TTestNodeStatusDirectory
    : public INodeStatusDirectory
{
public:
    void UpdateSuspicionMarkTime(
        TNodeId /*nodeId*/,
        TStringBuf /*address*/,
        bool /*suspicious*/,
        std::optional<TInstant> /*previousMarkTime*/) override
    { }

    THashMap<TNodeId, TInstant> RetrieveSuspicionMarkTimes(
        TRange<TNodeId> nodeIds) const override
    {
        auto suspiciousNodeCount = SuspiciousNodeCount_.exchange(0);

        THashMap<TNodeId, TInstant> result;
        for (int index = 0; index < std::min<int>(suspiciousNodeCount, std::ssize(nodeIds)); ++index) {
            result[nodeIds[index]] = TInstant::Now();
        }

        return result;
    }

    bool ShouldMarkNodeSuspicious(const TError& /*error*/) const override
    {
        YT_ABORT();
    }

    void SetSuspicousNodeCount(int suspiciousNodeCount)
    {
        SuspiciousNodeCount_ = suspiciousNodeCount;
    }

private:
    mutable std::atomic<int> SuspiciousNodeCount_ = 0;
};

////////////////////////////////////////////////////////////////////////////////

struct TProbeStatistics
{
    int DiskQueueSize = 0;
    int NetQueueSize = 0;
};

struct TTestCase
{
    int BatchCount = 1;
    int NodeCount = 3;
    int BlockCount = 10;
    int RequestInBatch = 10;
    int BlockInRequest = 2;
    bool Sequentially = true;
    bool EnableChunkProber = false;
    bool PartiallyThrottling = false;
    bool PartiallyBanns = false;
    std::optional<i64> BlockSetSubrequestThreshold;
    std::vector<std::pair<int, TDuration>> PartialPeerProbingTimeouts;
    bool MarkSomeNodesSuspicious = false;
    std::optional<std::vector<TProbeStatistics>> ProbeResults;
    std::optional<THashSet<int>> SelectedPeers;
    std::optional<double> IoFairShareWeight = 2.5;
    std::optional<double> JobIoFairShareWeight = 3.5;
    bool EnableJobIoStatistics = true;
    std::optional<TForwardedIOFairShareState> ForwardedIOFairShareState;
    bool ExpectUnbatchedReads = false;
    bool IOFairShareEnabled = true;
};

////////////////////////////////////////////////////////////////////////////////

class TTestDataNodeService
    : public NRpc::TServiceBase
{
public:
    struct TRecordedGetBlockSetRequest
    {
        std::vector<int> BlockIndexes;
        bool FetchNodeDescriptors = false;
    };

    explicit TTestDataNodeService(IInvokerPtr invoker)
        : NRpc::TServiceBase(
            std::move(invoker),
            TDataNodeServiceProxy::GetDescriptor(),
            NLogging::TLogger("Test"))
    {
        RegisterMethod(RPC_SERVICE_METHOD_DESC(ProbeBlockSet));
        RegisterMethod(RPC_SERVICE_METHOD_DESC(GetBlockSet));
        RegisterMethod(RPC_SERVICE_METHOD_DESC(GetBlockRange));
        RegisterMethod(RPC_SERVICE_METHOD_DESC(GetChunkMeta));
    }

    void ReplyWithFatalError()
    {
        if (HasFatalError_.load()) {
            THROW_ERROR_EXCEPTION(TError("Unknown error"));
        }
    }

    template <class TContext, class TResponse>
    bool ReplyWithThrottle(
        const TIntrusivePtr<TContext>& context,
        TResponse* response)
    {
        ReplyWithFatalError();
        if (EnablePartialThrottling_.load() && (Generator_.Generate<unsigned long>() % 3 == 0)) {
            response->set_net_throttling(true);
            context->Reply();
            return true;
        } else {
            return false;
        }
    }

    DECLARE_RPC_SERVICE_METHOD(NChunkClient::NProto, ProbeBlockSet)
    {
        if (PostponeProbingReply_.load()) {
            TDelayedExecutor::WaitForDuration(TDuration::Seconds(5));
        }

        LastProbeFetchNodeDescriptors_.store(request->fetch_node_descriptors());
        LastProbeAllyReplicasRevision_.Store(request->ally_replicas_revision());

        auto chunkId = FromProto<TChunkId>(request->chunk_id());
        response->set_has_complete_chunk(ChunkBlocks_.contains(chunkId));

        if (ReplyWithThrottle(context, response)) {
            return;
        }

        auto blockIndexes = FromProto<std::vector<int>>(request->block_indexes());

        bool hasCompleteChunk = ChunkBlocks_.contains(chunkId);
        response->set_has_complete_chunk(hasCompleteChunk);

        if (ProbeStatistics_) {
            response->set_disk_queue_size(ProbeStatistics_->DiskQueueSize);
            response->set_net_queue_size(ProbeStatistics_->NetQueueSize);
        }

        if (request->enable_p2p() && !ProbeP2PPeers_.empty()) {
            for (int blockIndex : blockIndexes) {
                auto* peerDescriptor = response->add_peer_descriptors();
                peerDescriptor->set_block_index(blockIndex);

                for (auto peerNodeId : ProbeP2PPeers_) {
                    peerDescriptor->add_node_ids(ToProto(peerNodeId));
                }
            }
        }

        if (AllyReplicas_ &&
            AllyReplicas_->Revision > FromProto<NHydra::TRevision>(request->ally_replicas_revision()))
        {
            ToProto(response->mutable_ally_replicas(), *AllyReplicas_);
        }

        if (request->fetch_node_descriptors() && ExtraNodeDirectory_) {
            *response->mutable_node_directory() = *ExtraNodeDirectory_;
        }

        context->Reply();
    }

    DECLARE_RPC_SERVICE_METHOD(NChunkClient::NProto, GetBlockSet)
    {
        auto requestCount = GetBlockSetRequestCount_.fetch_add(1) + 1;
        if (requestCount == 1 && BlockFirstGetBlockSet_.load()) {
            FirstGetBlockSetStarted_.TrySet();
            WaitFor(FirstGetBlockSetRelease_.ToFuture().WithTimeout(TDuration::Seconds(10)))
                .ThrowOnError();
        }

        if (ReadRequestBarrierSize_ > 0) {
            if (requestCount == ReadRequestBarrierSize_) {
                ReadRequestBarrier_.Set();
            }
            WaitFor(ReadRequestBarrier_.ToFuture().WithTimeout(TDuration::Seconds(10)))
                .ThrowOnError();
        }

        SetCalled();
        DataRequestCalled_.store(true);
        LastGetBlockSetFetchNodeDescriptors_.store(request->fetch_node_descriptors());
        LastGetBlockSetAllyReplicasRevision_.Store(request->ally_replicas_revision());
        LastHasIoConsumed_.store(request->has_io_consumed());
        LastIoConsumed_.store(request->io_consumed());
        LastIoConsumerId_.Store(request->has_io_consumer_id() ? FromProto<TGuid>(request->io_consumer_id()) : TGuid());

        if (request->has_io_fair_share_weight()) {
            LastIoFairShareWeight_.store(request->io_fair_share_weight());
        } else {
            LastIoFairShareWeight_.store(-1);
        }

        auto chunkId = FromProto<TChunkId>(request->chunk_id());
        response->set_has_complete_chunk(ChunkBlocks_.contains(chunkId));

        if (ReplyWithThrottle(context, response)) {
            return;
        }

        if (AllyReplicas_ &&
            AllyReplicas_->Revision > FromProto<NHydra::TRevision>(request->ally_replicas_revision()))
        {
            ToProto(response->mutable_ally_replicas(), *AllyReplicas_);

            if (request->fetch_node_descriptors() && ExtraNodeDirectory_) {
                *response->mutable_node_directory() = *ExtraNodeDirectory_;
            }
        }

        auto blockIndexes = FromProto<std::vector<int>>(request->block_indexes());
        {
            auto guard = Guard(RecordedGetBlockSetRequestsLock_);
            RecordedGetBlockSetRequests_.push_back(TRecordedGetBlockSetRequest{
                .BlockIndexes = blockIndexes,
                .FetchNodeDescriptors = request->fetch_node_descriptors(),
            });
        }

        auto blocks = GetBlocksByIndexes(chunkId, blockIndexes);

        ToProto(response->mutable_chunk_reader_statistics(), GetChunkReaderStatistics(blocks));

        SetRpcAttachedBlocks(response, blocks);
        context->Reply();
    }

    DECLARE_RPC_SERVICE_METHOD(NChunkClient::NProto, GetBlockRange)
    {
        SetCalled();
        DataRequestCalled_.store(true);
        LastHasIoConsumed_.store(request->has_io_consumed());
        LastIoConsumed_.store(request->io_consumed());
        LastIoConsumerId_.Store(request->has_io_consumer_id() ? FromProto<TGuid>(request->io_consumer_id()) : TGuid());

        if (request->has_io_fair_share_weight()) {
            LastIoFairShareWeight_.store(request->io_fair_share_weight());
        } else {
            LastIoFairShareWeight_.store(-1);
        }

        auto chunkId = FromProto<TChunkId>(request->chunk_id());
        response->set_has_complete_chunk(ChunkBlocks_.contains(chunkId));

        if (ReplyWithThrottle(context, response)) {
            return;
        }

        int firstBlockIndex = request->first_block_index();
        int blockCount = request->block_count();

        std::vector<int> blockIndexes;
        blockIndexes.resize(blockCount);

        for (int index = 0; index < blockCount; index++) {
            blockIndexes[index] = firstBlockIndex + index;
        }

        auto blocks = GetBlocksByIndexes(chunkId, blockIndexes);

        ToProto(response->mutable_chunk_reader_statistics(), GetChunkReaderStatistics(blocks));

        SetRpcAttachedBlocks(response, blocks);
        context->Reply();
    }

    DECLARE_RPC_SERVICE_METHOD(NChunkClient::NProto, GetChunkMeta)
    {
        SetCalled();

        if (ReplyWithThrottle(context, response)) {
            return;
        }

        auto chunkId = FromProto<TChunkId>(request->chunk_id());
        auto metaIt = ChunkMetas_.find(chunkId);

        if (metaIt.IsEnd()) {
            THROW_ERROR_EXCEPTION("Chunk meta not found for chunk %v", chunkId);
        }

        *response->mutable_chunk_meta() = metaIt->second;
        context->Reply();
    }

    void SetChunkBlocks(
        TChunkId chunkId,
        const std::vector<TSharedRef>& blocks)
    {
        THashMap<int, TSharedRef> blockMap;
        for (int index = 0; index < std::ssize(blocks); index++) {
            blockMap.emplace(index, blocks[index]);
        }

        ChunkBlocks_.emplace(chunkId, std::move(blockMap));
    }

    void SetPartiallyResponse(bool enablePartiallyResponse)
    {
        EnablePartiallyResponse_.store(enablePartiallyResponse);
    }

    void SetFatalError()
    {
        HasFatalError_.store(true);
    }

    void SetPartiallyThrottle(bool enablePartiallyThrottle)
    {
        EnablePartialThrottling_.store(enablePartiallyThrottle);
    }

    void SetPostponeProbingReply(bool postponeProbingReply)
    {
        PostponeProbingReply_.store(postponeProbingReply);
    }

    void SetIOFairShareEnabled(bool ioFairShareEnabled)
    {
        IOFairShareEnabled_.store(ioFairShareEnabled);
    }

    void SetChunkMeta(
        TChunkId chunkId,
        NProto::TChunkMeta chunkMeta)
    {
        ChunkMetas_.emplace(chunkId, std::move(chunkMeta));
    }

    void SetProbeStatistics(TProbeStatistics probeStatistics)
    {
        ProbeStatistics_ = std::move(probeStatistics);
    }

    void SetReadRequestBarrier(int requestCount)
    {
        ReadRequestBarrierSize_ = requestCount;
    }

    int GetBlockSetRequestCount() const
    {
        return GetBlockSetRequestCount_.load();
    }

    void SetCalled()
    {
        PeerCalled_ = true;
    }

    bool IsCalled()
    {
        return PeerCalled_;
    }

    double GetLastIoFairShareWeight() const
    {
        return LastIoFairShareWeight_.load();
    }

    i64 GetLastIoConsumed() const
    {
        return LastIoConsumed_.load();
    }

    bool GetLastHasIoConsumed() const
    {
        return LastHasIoConsumed_.load();
    }

    TGuid GetLastIoConsumerId() const
    {
        return LastIoConsumerId_.Load();
    }

    bool IsDataRequestCalled() const
    {
        return DataRequestCalled_.load();
    }

    void SetProbeP2PPeers(std::vector<TNodeId> peers)
    {
        ProbeP2PPeers_ = std::move(peers);
    }

    void SetAllyReplicas(TAllyReplicasInfo allyReplicas)
    {
        AllyReplicas_ = std::move(allyReplicas);
    }

    void SetExtraNodeDirectory(NNodeTrackerClient::NProto::TNodeDirectory nodeDirectory)
    {
        ExtraNodeDirectory_ = std::move(nodeDirectory);
    }

    bool GetLastProbeFetchNodeDescriptors() const
    {
        return LastProbeFetchNodeDescriptors_.load();
    }

    std::optional<ui64> GetLastProbeAllyReplicasRevision() const
    {
        return LastProbeAllyReplicasRevision_.Load();
    }

    bool GetLastGetBlockSetFetchNodeDescriptors() const
    {
        return LastGetBlockSetFetchNodeDescriptors_.load();
    }

    std::optional<ui64> GetLastGetBlockSetAllyReplicasRevision() const
    {
        return LastGetBlockSetAllyReplicasRevision_.Load();
    }

    void ResetRecordedAllyReplicasRevisions()
    {
        LastProbeAllyReplicasRevision_.Store(std::nullopt);
        LastGetBlockSetAllyReplicasRevision_.Store(std::nullopt);
    }

    void BlockFirstGetBlockSet()
    {
        BlockFirstGetBlockSet_.store(true);
    }

    TFuture<void> GetFirstGetBlockSetStartedFuture() const
    {
        return FirstGetBlockSetStarted_.ToFuture();
    }

    void ReleaseFirstGetBlockSet()
    {
        FirstGetBlockSetRelease_.TrySet();
    }

    std::vector<TRecordedGetBlockSetRequest> GetRecordedGetBlockSetRequests() const
    {
        auto guard = Guard(RecordedGetBlockSetRequestsLock_);
        return RecordedGetBlockSetRequests_;
    }

private:
    THashMap<TChunkId, THashMap<int, TSharedRef>> ChunkBlocks_;
    THashMap<TChunkId, NProto::TChunkMeta> ChunkMetas_;

    std::atomic<bool> EnablePartiallyResponse_ = false;
    std::atomic<bool> EnablePartialThrottling_ = false;
    std::atomic<bool> HasFatalError_ = false;
    std::atomic<bool> PostponeProbingReply_ = false;
    std::atomic<bool> IOFairShareEnabled_ = true;
    std::optional<TProbeStatistics> ProbeStatistics_;
    std::vector<TNodeId> ProbeP2PPeers_;
    std::optional<TAllyReplicasInfo> AllyReplicas_;
    std::optional<NNodeTrackerClient::NProto::TNodeDirectory> ExtraNodeDirectory_;
    std::atomic<bool> LastProbeFetchNodeDescriptors_ = false;
    TAtomicObject<std::optional<ui64>> LastProbeAllyReplicasRevision_;
    std::atomic<bool> LastGetBlockSetFetchNodeDescriptors_ = false;
    TAtomicObject<std::optional<ui64>> LastGetBlockSetAllyReplicasRevision_;
    bool PeerCalled_ = false;
    std::atomic<double> LastIoFairShareWeight_ = -1;
    std::atomic<bool> LastHasIoConsumed_ = false;
    std::atomic<i64> LastIoConsumed_ = 0;
    TAtomicObject<TGuid> LastIoConsumerId_;
    std::atomic<bool> DataRequestCalled_ = false;
    std::atomic<int> GetBlockSetRequestCount_ = 0;
    int ReadRequestBarrierSize_ = 0;
    const TPromise<void> ReadRequestBarrier_ = NewPromise<void>();
    std::atomic<bool> BlockFirstGetBlockSet_ = false;
    const TPromise<void> FirstGetBlockSetStarted_ = NewPromise<void>();
    const TPromise<void> FirstGetBlockSetRelease_ = NewPromise<void>();
    YT_DECLARE_SPIN_LOCK(TSpinLock, RecordedGetBlockSetRequestsLock_);
    std::vector<TRecordedGetBlockSetRequest> RecordedGetBlockSetRequests_;

    TRandomGenerator Generator_{42};

    std::vector<TBlock> GetBlocksByIndexes(
        TChunkId chunkId,
        std::vector<int> blockIndexes)
    {
        auto blockChunksIt = ChunkBlocks_.find(chunkId);

        std::vector<TBlock> blocks;

        if (blockChunksIt.IsEnd()) {
            blocks.resize(blockIndexes.size());
        } else {
            auto& blockMap = blockChunksIt->second;
            blocks.reserve(blockIndexes.size());

            for (int index = 0; index < std::ssize(blockIndexes); index++) {
                if (auto it = blockMap.find(blockIndexes[index])) {
                    blocks.push_back(TBlock(it->second));
                } else {
                    blocks.push_back(TBlock());
                }
            }
        }

        if (EnablePartiallyResponse_.load()) {
            if (Generator_.Generate<ui64>() % 2 == 0) {
                return {blocks[0]};
            } else {
                for (auto& block : blocks) {
                    if (Generator_.Generate<ui64>() % 2 == 0) {
                        block = TBlock();
                    }
                }

                return blocks;
            }
        } else {
            return blocks;
        }
    }

    TChunkReaderStatisticsPtr GetChunkReaderStatistics(const std::vector<TBlock>& blocks)
    {
        auto statistics = New<TChunkReaderStatistics>();
        for (const auto& block : blocks) {
            statistics->DataBytesReadFromDisk += block.Size();
        }
        statistics->WastedDataBytesReadFromDisk = statistics->DataBytesReadFromDisk.load() / 2;
        statistics->MetaBytesReadFromDisk = 17;

        if (IOFairShareEnabled_.load()) {
            statistics->IOConsumed = statistics->DataBytesReadFromDisk.load() + statistics->MetaBytesReadFromDisk.load();
        }

        return statistics;
    }
};

////////////////////////////////////////////////////////////////////////////////

std::string GenerateRandomString(size_t size, TRandomGenerator* generator)
{
    std::string result;
    result.reserve(size + sizeof(ui64));
    while (result.size() < size) {
        ui64 value = generator->Generate<ui64>();
        result += TStringBuf(reinterpret_cast<const char*>(&value), sizeof(value));
    }
    result.resize(size);
    return result;
}

std::vector<TSharedRef> CreateBlocks(int count, TRandomGenerator* generator)
{
    std::vector<TSharedRef> blocks;
    blocks.reserve(count);

    for (int index = 0; index < count; index++) {
        int size = 10 + generator->Generate<ui32>() % 11;
        blocks.push_back(TSharedRef::FromString(GenerateRandomString(size, generator)));
    }

    return blocks;
}

TChunkReaderHostPtr CreateChunkReaderHost(const NApi::NNative::IConnectionPtr& connection)
{
    auto localDescriptor = NNodeTrackerClient::TNodeDescriptor(
        {std::pair("default", "localhost")},
        "localhost",
        /*rack*/ {},
        /*dc*/ {});
    return New<TChunkReaderHost>(
        connection->CreateNativeClient(NApi::NNative::TClientOptions::FromUser("user")),
        std::move(localDescriptor),
        CreateClientBlockCache(
            New<TBlockCacheConfig>(),
            EBlockType::CompressedData,
            GetNullMemoryUsageTracker()),
        /*chunkMetaCache*/ nullptr,
        /*bandwidthThrottlerProvider*/ TPerCategoryThrottlerProvider(),
        /*rpsThrottler*/ nullptr,
        /*mediumThrottler*/ nullptr,
        /*trafficMeter*/ nullptr);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace

class TReplicationReaderTest
    : public ::testing::Test
    , public ::testing::WithParamInterface<TTestCase>
{ };

TEST_P(TReplicationReaderTest, ReadTest)
{
    auto testCase = GetParam();

    auto nodeCount = testCase.NodeCount;
    auto blockCount = testCase.BlockCount;
    auto batchCount = testCase.BatchCount;
    auto requestInBatch = testCase.RequestInBatch;
    auto sequentially = testCase.Sequentially;
    auto probeResults = testCase.ProbeResults;
    auto selectedPeers = testCase.SelectedPeers;

    if (testCase.ExpectUnbatchedReads) {
        ASSERT_EQ(nodeCount, 1);
        ASSERT_EQ(blockCount, 1);
        ASSERT_EQ(batchCount, 1);
        ASSERT_GT(requestInBatch, 1);
        ASSERT_TRUE(testCase.EnableChunkProber);
    }

    if (probeResults || selectedPeers) {
        EXPECT_TRUE(probeResults && selectedPeers && testCase.EnableChunkProber && std::ssize(*probeResults) == nodeCount);
    }

    auto pool = NConcurrency::CreateThreadPool(16, "Worker");
    auto invoker = pool->GetInvoker();
    auto nodeDirectory = New<NNodeTrackerClient::TNodeDirectory>();
    auto memoryTracker = CreateNodeMemoryTracker(32_MB, New<TNodeMemoryTrackerConfig>(), {});

    std::vector<TIntrusivePtr<TTestDataNodeService>> services;
    THashMap<std::string, IServicePtr> addressToService;

    auto chunkId = NObjectClient::MakeRandomId(NObjectClient::EObjectType::Chunk, NObjectClient::TCellTag(0xf003));

    TRandomGenerator generator(42);
    auto blocks = CreateBlocks(blockCount, &generator);

    TChunkReplicaList replicas;
    int nodesToBan = testCase.PartiallyBanns ? nodeCount / 3 : 0;

    for (int index = 0; index < nodeCount; ++index) {
        // TODO(babenko): switch to std::string
        auto address = std::string(Format("local:%v", index));
        nodeDirectory->AddDescriptor(
            NNodeTrackerClient::TNodeId(index),
            NNodeTrackerClient::TNodeDescriptor(address));

        services.push_back(New<TTestDataNodeService>(invoker));
        auto service = services.back();
        addressToService[address] = service;
        service->SetChunkBlocks(chunkId, blocks);
        service->SetPartiallyThrottle(testCase.PartiallyThrottling);
        service->SetIOFairShareEnabled(testCase.IOFairShareEnabled);
        if (testCase.ExpectUnbatchedReads) {
            // Keep the first response pending until every overlapping read gets its own RPC.
            service->SetReadRequestBarrier(requestInBatch);
        }

        if (nodesToBan > 0) {
            nodesToBan--;
            service->SetFatalError();
        }

        if (!testCase.PartialPeerProbingTimeouts.empty() && index == 0) {
            service->SetPostponeProbingReply(true);
        }

        if (probeResults) {
            service->SetProbeStatistics((*probeResults)[index]);
        }

        replicas.emplace_back(NNodeTrackerClient::TNodeId(index), index);
    }

    auto options = New<TRemoteReaderOptions>();
    options->AllowFetchingSeedsFromMaster = false;

    auto channelFactory = CreateTestChannelFactory(addressToService, THashMap<std::string, IServicePtr>());

    auto nodeStatusDirectory = testCase.MarkSomeNodesSuspicious
        ? New<TTestNodeStatusDirectory>()
        : nullptr;

    auto connection = CreateConnection(
        std::move(channelFactory),
        {"default"},
        std::move(nodeDirectory),
        nodeStatusDirectory,
        invoker,
        memoryTracker);

    EXPECT_CALL(*connection, CreateNativeClient).WillRepeatedly([&connection, &memoryTracker] (const NApi::NNative::TClientOptions& options) -> NApi::NNative::IClientPtr
        {
            return New<NApi::NNative::TClient>(connection, options, memoryTracker);
        });
    EXPECT_CALL(*connection, GetPrimaryMasterCellId).Times(testing::AtLeast(1));
    EXPECT_CALL(*connection, GetClusterDirectory).Times(testing::AtLeast(1));
    EXPECT_CALL(*connection, SubscribeReconfigured).Times(testing::AtLeast(1));
    EXPECT_CALL(*connection, UnsubscribeReconfigured).Times(testing::AtLeast(1));
    EXPECT_CALL(*connection, GetPrimaryMasterCellTag).Times(testing::AtLeast(1));
    EXPECT_CALL(*connection, GetSecondaryMasterCellTags).Times(testing::AtLeast(1));

    auto readerHost = CreateChunkReaderHost(connection);

    auto config = New<TReplicationReaderConfig>();
    config->UseChunkProber = testCase.EnableChunkProber;
    config->UseReadBlocksBatcher = testCase.EnableChunkProber;
    config->BackoffTimeMultiplier = 1.01;
    config->MinBackoffTime = TDuration::MilliSeconds(1);
    config->MaxBackoffTime = TDuration::MilliSeconds(1);
    config->BlockSetSubrequestThreshold = testCase.BlockSetSubrequestThreshold;
    config->PartialPeerProbingTimeouts = testCase.PartialPeerProbingTimeouts;
    config->IoFairShareWeight = testCase.IoFairShareWeight;
    if (testCase.ExpectUnbatchedReads) {
        config->RetryCount = 1;
        config->PassCount = 1;
    }
    config->Postprocess();

    auto reader = CreateReplicationReader(
        std::move(config),
        std::move(options),
        std::move(readerHost),
        chunkId,
        std::move(replicas));

    i64 minBytesToRead = 0;
    i64 maxBytesToRead = 0;
    std::vector<bool> requestedBlockMask(blockCount);

    IChunkReader::TReadBlocksOptions readBlockOptions;
    auto consumerId = TGuid::Create();
    auto jobIoMeter = New<TJobIoMeter>(TDuration::Hours(1), testCase.EnableJobIoStatistics, consumerId);
    if (testCase.JobIoFairShareWeight) {
        jobIoMeter->SetIoFairShareWeight(*testCase.JobIoFairShareWeight);
    }
    readBlockOptions.ClientOptions.JobIoMeter = jobIoMeter;
    readBlockOptions.ClientOptions.ForwardedIOFairShareState = testCase.ForwardedIOFairShareState;
    for (int batchIndex = 0; batchIndex < batchCount; batchIndex++) {
        std::vector<TFuture<std::vector<TBlock>>> futures;

        int requestSize = std::max(std::max(blockCount / requestInBatch, 1), testCase.BlockInRequest);

        for (int requestIndex = 0; requestIndex < requestInBatch; requestIndex++) {
            if (testCase.MarkSomeNodesSuspicious) {
                int suspiciousNodeCount = requestIndex % (nodeCount + 1);
                nodeStatusDirectory->SetSuspicousNodeCount(suspiciousNodeCount);
            }

            std::vector<int> blockIndexes;
            int blockInRequestCount = std::max<int>(generator.Generate<ui64>() % requestSize, 1);
            for (int blockIndex = 0; blockIndex < blockInRequestCount; blockIndex++) {
                if (sequentially) {
                    blockIndexes.push_back((requestIndex + blockIndex) % blockCount);
                } else {
                    blockIndexes.push_back(generator.Generate<ui64>() % blockCount);
                }
            }

            // Blocks may be requested in any order. Shuffle block indexes.
            for (int index = 0; index < std::ssize(blockIndexes); ++index) {
                std::swap(blockIndexes[index], blockIndexes[generator.Generate<ui64>() % (index + 1)]);
            }

            auto estimatedBytesToRead = 0;
            for (int blockIndex : blockIndexes) {
                maxBytesToRead += blocks[blockIndex].Size();
                estimatedBytesToRead += blocks[blockIndex].Size();
                if (!requestedBlockMask[blockIndex]) {
                    requestedBlockMask[blockIndex] = true;
                    minBytesToRead += blocks[blockIndex].Size();
                }
            }

            readBlockOptions.EstimatedSize = estimatedBytesToRead;

            auto future = reader->ReadBlocks(readBlockOptions, blockIndexes)
                .Apply(BIND([=] (const std::vector<TBlock>& returnedBlocks) {
                    EXPECT_EQ(blockIndexes.size(), returnedBlocks.size());
                    int index = 0;
                    for (const auto& block : returnedBlocks) {
                        EXPECT_EQ(TBlock(blocks[blockIndexes[index]]).GetOrComputeChecksum(), block.GetOrComputeChecksum());
                        index++;
                    }
                    return returnedBlocks;
                }).AsyncVia(invoker));
            futures.push_back(std::move(future));
        }

        WaitFor(AllSucceeded(std::move(futures)))
            .ThrowOnError();
    }

    if (selectedPeers) {
        for (int index = 0; index < std::ssize(services); ++index) {
            EXPECT_EQ(selectedPeers->contains(index), services[index]->IsCalled());
        }
    }

    auto statistics = readBlockOptions.ClientOptions.ChunkReaderStatistics;

    EXPECT_GE(statistics->DataBytesReadFromDisk, minBytesToRead);
    EXPECT_LE(statistics->DataBytesReadFromDisk, maxBytesToRead);

    // Wasted bytes are already included in the total disk reads.
    auto expectedReportedIoConsumed = testCase.IOFairShareEnabled
        ? statistics->DataBytesReadFromDisk.load() + statistics->MetaBytesReadFromDisk.load()
        : 0;
    auto expectedIoConsumed = testCase.EnableJobIoStatistics ? expectedReportedIoConsumed : 0;
    EXPECT_EQ(statistics->IOConsumed.load(), expectedReportedIoConsumed);
    EXPECT_EQ(jobIoMeter->GetIoConsumedInWindow(), expectedIoConsumed);

    auto expectedHasIoConsumed = testCase.EnableJobIoStatistics;
    std::optional<double> expectedIoFairShareWeight;
    if (const auto& state = testCase.ForwardedIOFairShareState) {
        expectedHasIoConsumed = state->IOConsumed.has_value();
        expectedIoFairShareWeight = state->IOFairShareWeight;
    } else if (testCase.EnableJobIoStatistics) {
        expectedIoFairShareWeight = testCase.IoFairShareWeight
            ? testCase.IoFairShareWeight
            : testCase.JobIoFairShareWeight;
    }
    bool dataRequestObserved = false;
    for (const auto& service : services) {
        if (!service->IsDataRequestCalled()) {
            continue;
        }

        dataRequestObserved = true;
        EXPECT_EQ(service->GetLastHasIoConsumed(), expectedHasIoConsumed);
        if (testCase.ForwardedIOFairShareState && expectedHasIoConsumed) {
            EXPECT_EQ(service->GetLastIoConsumed(), *testCase.ForwardedIOFairShareState->IOConsumed);
        }
        auto expectedIoConsumerId = testCase.ForwardedIOFairShareState
            ? testCase.ForwardedIOFairShareState->IOConsumerId
            : (testCase.EnableJobIoStatistics ? consumerId : TGuid());
        EXPECT_EQ(service->GetLastIoConsumerId(), expectedIoConsumerId);
        EXPECT_EQ(service->GetLastIoFairShareWeight(), expectedIoFairShareWeight.value_or(-1));
    }
    EXPECT_TRUE(dataRequestObserved);
    if (testCase.ExpectUnbatchedReads) {
        EXPECT_EQ(services.front()->GetBlockSetRequestCount(), requestInBatch);
    }

    pool->Shutdown();
    memoryTracker->ClearTrackers();
}

INSTANTIATE_TEST_SUITE_P(
    TReplicationReaderTest,
    TReplicationReaderTest,
    ::testing::Values(
        TTestCase{},
        TTestCase{
            .NodeCount = 1,
            .BlockCount = 1,
            .RequestInBatch = 3,
            .BlockInRequest = 1,
            .EnableChunkProber = true,
            .ForwardedIOFairShareState = TForwardedIOFairShareState{
                .IOConsumed = 12345,
                .IOFairShareWeight = 1.25,
                .IOConsumerId = TGuid(/*part0*/ 1, /*part1*/ 2, /*part2*/ 3, /*part3*/ 4),
            },
            .ExpectUnbatchedReads = true,
        },
        TTestCase{
            .NodeCount = 1,
            .BlockCount = 1,
            .RequestInBatch = 3,
            .BlockInRequest = 1,
            .EnableChunkProber = true,
            .ForwardedIOFairShareState = TForwardedIOFairShareState{0, 0.0},
            .ExpectUnbatchedReads = true,
        },
        TTestCase{
            .EnableChunkProber = true,
            .ForwardedIOFairShareState = TForwardedIOFairShareState{},
        },
        TTestCase{
            .EnableChunkProber = true,
            .IOFairShareEnabled = false,
        },
        TTestCase{
            .EnableChunkProber = true,
            .ForwardedIOFairShareState = TForwardedIOFairShareState{12345, std::nullopt},
        },
        TTestCase{
            .EnableChunkProber = true,
            .ForwardedIOFairShareState = TForwardedIOFairShareState{std::nullopt, 1.25},
        },
        TTestCase{
            .NodeCount = 1,
            .BlockCount = 1,
            .RequestInBatch = 3,
            .BlockInRequest = 1,
            .EnableChunkProber = true,
            .EnableJobIoStatistics = false,
            .ForwardedIOFairShareState = TForwardedIOFairShareState{12345, 1.25},
            .ExpectUnbatchedReads = true,
        },
        TTestCase{
            .NodeCount = 1,
            .BlockCount = 1,
            .RequestInBatch = 3,
            .BlockInRequest = 1,
            .EnableChunkProber = true,
            .ExpectUnbatchedReads = true,
        },
        TTestCase{
            .NodeCount = 1,
            .BlockCount = 1,
            .RequestInBatch = 3,
            .BlockInRequest = 1,
            .EnableChunkProber = true,
            .IoFairShareWeight = std::nullopt,
            .ExpectUnbatchedReads = true,
        },
        TTestCase{
            .NodeCount = 1,
            .BlockCount = 1,
            .RequestInBatch = 3,
            .BlockInRequest = 1,
            .EnableChunkProber = true,
            .IoFairShareWeight = std::nullopt,
            .JobIoFairShareWeight = 0.0,
            .ExpectUnbatchedReads = true,
        },
        TTestCase{
            .IoFairShareWeight = std::nullopt,
        },
        TTestCase{
            .EnableChunkProber = true,
            .EnableJobIoStatistics = false,
        },
        TTestCase{
            .EnableChunkProber = true,
            .IoFairShareWeight = std::nullopt,
            .JobIoFairShareWeight = std::nullopt,
        },
        TTestCase{
            .BatchCount = 16,
            .NodeCount = 3,
            .BlockCount = 1024,
            .RequestInBatch = 32,
            .BlockInRequest = 16,
            .Sequentially = true,
            .EnableChunkProber = false,
        },
        TTestCase{
            .BatchCount = 16,
            .NodeCount = 3,
            .BlockCount = 1024,
            .RequestInBatch = 32,
            .BlockInRequest = 16,
            .Sequentially = true,
            .EnableChunkProber = false,
        },
        TTestCase{
            .BatchCount = 16,
            .NodeCount = 3,
            .BlockCount = 1024,
            .RequestInBatch = 32,
            .BlockInRequest = 16,
            .EnableChunkProber = true,
        },
        TTestCase{
            .BatchCount = 16,
            .NodeCount = 3,
            .BlockCount = 1024,
            .RequestInBatch = 32,
            .BlockInRequest = 16,
            .Sequentially = true,
            .EnableChunkProber = true,
        },
        TTestCase{
            .BatchCount = 16,
            .NodeCount = 3,
            .BlockCount = 1024,
            .RequestInBatch = 32,
            .BlockInRequest = 16,
            .Sequentially = true,
            .EnableChunkProber = false,
            .PartiallyThrottling = true,
        },
        TTestCase{
            .BatchCount = 16,
            .NodeCount = 3,
            .BlockCount = 1024,
            .RequestInBatch = 32,
            .BlockInRequest = 16,
            .Sequentially = false,
            .EnableChunkProber = false,
            .PartiallyThrottling = true,
        },
        TTestCase{
            .BatchCount = 16,
            .NodeCount = 3,
            .BlockCount = 1024,
            .RequestInBatch = 32,
            .BlockInRequest = 16,
            .Sequentially = false,
            .EnableChunkProber = true,
            .PartiallyThrottling = true,
        },
        TTestCase{
            .BatchCount = 16,
            .NodeCount = 3,
            .BlockCount = 1024,
            .RequestInBatch = 32,
            .BlockInRequest = 16,
            .Sequentially = true,
            .EnableChunkProber = true,
            .PartiallyThrottling = true,
        },
        TTestCase{
            .BatchCount = 16,
            .NodeCount = 3,
            .BlockCount = 1024,
            .RequestInBatch = 32,
            .BlockInRequest = 16,
            .Sequentially = true,
            .EnableChunkProber = false,
            .PartiallyBanns = true,
        },
        TTestCase{
            .BatchCount = 16,
            .NodeCount = 3,
            .BlockCount = 1024,
            .RequestInBatch = 32,
            .BlockInRequest = 16,
            .Sequentially = false,
            .EnableChunkProber = false,
            .PartiallyBanns = true,
        },
        TTestCase{
            .BatchCount = 16,
            .NodeCount = 3,
            .BlockCount = 1024,
            .RequestInBatch = 32,
            .BlockInRequest = 16,
            .Sequentially = false,
            .EnableChunkProber = true,
            .PartiallyBanns = true,
        },
        TTestCase{
            .BatchCount = 16,
            .NodeCount = 3,
            .BlockCount = 1024,
            .RequestInBatch = 32,
            .BlockInRequest = 16,
            .Sequentially = true,
            .EnableChunkProber = true,
            .PartiallyBanns = true,
        },
        TTestCase{
            .BatchCount = 16,
            .NodeCount = 3,
            .BlockCount = 1024,
            .RequestInBatch = 32,
            .BlockInRequest = 16,
            .Sequentially = true,
            .EnableChunkProber = false,
            .PartiallyThrottling = true,
            .PartiallyBanns = true,
        },
        TTestCase{
            .BatchCount = 16,
            .NodeCount = 3,
            .BlockCount = 1024,
            .RequestInBatch = 32,
            .BlockInRequest = 16,
            .Sequentially = false,
            .EnableChunkProber = false,
            .PartiallyThrottling = true,
            .PartiallyBanns = true,
        },
        TTestCase{
            .BatchCount = 16,
            .NodeCount = 3,
            .BlockCount = 1024,
            .RequestInBatch = 32,
            .BlockInRequest = 16,
            .Sequentially = false,
            .EnableChunkProber = true,
            .PartiallyThrottling = true,
            .PartiallyBanns = true,
        },
        TTestCase{
            .BatchCount = 16,
            .NodeCount = 3,
            .BlockCount = 1024,
            .RequestInBatch = 32,
            .BlockInRequest = 16,
            .Sequentially = true,
            .EnableChunkProber = true,
            .PartiallyThrottling = true,
            .PartiallyBanns = true,
        },
        TTestCase{
            .BatchCount = 16,
            .NodeCount = 3,
            .BlockCount = 1024,
            .RequestInBatch = 32,
            .BlockInRequest = 16,
            .Sequentially = true,
            .EnableChunkProber = false,
            .BlockSetSubrequestThreshold = 4,
        },
        TTestCase{
            .BatchCount = 16,
            .NodeCount = 3,
            .BlockCount = 1024,
            .RequestInBatch = 32,
            .BlockInRequest = 16,
            .Sequentially = false,
            .EnableChunkProber = false,
            .BlockSetSubrequestThreshold = 4,
        },
        TTestCase{
            .BatchCount = 16,
            .NodeCount = 3,
            .BlockCount = 1024,
            .RequestInBatch = 32,
            .BlockInRequest = 16,
            .Sequentially = false,
            .EnableChunkProber = true,
            .BlockSetSubrequestThreshold = 4,
        },
        TTestCase{
            .BatchCount = 16,
            .NodeCount = 3,
            .BlockCount = 1024,
            .RequestInBatch = 32,
            .BlockInRequest = 16,
            .Sequentially = true,
            .EnableChunkProber = true,
            .BlockSetSubrequestThreshold = 4,
        },
        TTestCase{
            .BatchCount = 16,
            .NodeCount = 3,
            .BlockCount = 1024,
            .RequestInBatch = 32,
            .BlockInRequest = 16,
            .Sequentially = true,
            .EnableChunkProber = false,
            .PartiallyThrottling = true,
            .BlockSetSubrequestThreshold = 240,
        },
        TTestCase{
            .BatchCount = 16,
            .NodeCount = 3,
            .BlockCount = 1024,
            .RequestInBatch = 32,
            .BlockInRequest = 16,
            .Sequentially = false,
            .EnableChunkProber = false,
            .PartiallyThrottling = true,
            .BlockSetSubrequestThreshold = 4,
        },
        TTestCase{
            .BatchCount = 16,
            .NodeCount = 3,
            .BlockCount = 1024,
            .RequestInBatch = 32,
            .BlockInRequest = 16,
            .Sequentially = false,
            .EnableChunkProber = true,
            .PartiallyThrottling = true,
            .BlockSetSubrequestThreshold = 240,
        },
        TTestCase{
            .BatchCount = 16,
            .NodeCount = 3,
            .BlockCount = 1024,
            .RequestInBatch = 32,
            .BlockInRequest = 16,
            .Sequentially = true,
            .EnableChunkProber = true,
            .PartiallyThrottling = true,
            .BlockSetSubrequestThreshold = 4,
        },
        TTestCase{
            .BatchCount = 16,
            .NodeCount = 3,
            .BlockCount = 1024,
            .RequestInBatch = 32,
            .BlockInRequest = 16,
            .Sequentially = true,
            .EnableChunkProber = false,
            .PartiallyBanns = true,
            .BlockSetSubrequestThreshold = 240,
        },
        TTestCase{
            .BatchCount = 16,
            .NodeCount = 3,
            .BlockCount = 1024,
            .RequestInBatch = 32,
            .BlockInRequest = 16,
            .Sequentially = false,
            .EnableChunkProber = false,
            .PartiallyBanns = true,
            .BlockSetSubrequestThreshold = 4,
        },
        TTestCase{
            .BatchCount = 16,
            .NodeCount = 3,
            .BlockCount = 1024,
            .RequestInBatch = 32,
            .BlockInRequest = 16,
            .Sequentially = false,
            .EnableChunkProber = true,
            .PartiallyBanns = true,
            .BlockSetSubrequestThreshold = 240,
        },
        TTestCase{
            .BatchCount = 16,
            .NodeCount = 3,
            .BlockCount = 1024,
            .RequestInBatch = 32,
            .BlockInRequest = 16,
            .Sequentially = true,
            .EnableChunkProber = true,
            .PartiallyBanns = true,
            .BlockSetSubrequestThreshold = 4,
        },
        TTestCase{
            .BatchCount = 16,
            .NodeCount = 3,
            .BlockCount = 1024,
            .RequestInBatch = 32,
            .BlockInRequest = 16,
            .Sequentially = true,
            .EnableChunkProber = false,
            .PartiallyThrottling = true,
            .PartiallyBanns = true,
            .BlockSetSubrequestThreshold = 240,
        },
        TTestCase{
            .BatchCount = 16,
            .NodeCount = 3,
            .BlockCount = 1024,
            .RequestInBatch = 32,
            .BlockInRequest = 16,
            .Sequentially = false,
            .EnableChunkProber = false,
            .PartiallyThrottling = true,
            .PartiallyBanns = true,
            .BlockSetSubrequestThreshold = 4,
        },
        TTestCase{
            .BatchCount = 16,
            .NodeCount = 3,
            .BlockCount = 1024,
            .RequestInBatch = 32,
            .BlockInRequest = 16,
            .Sequentially = false,
            .EnableChunkProber = true,
            .PartiallyThrottling = true,
            .PartiallyBanns = true,
            .BlockSetSubrequestThreshold = 240,
        },
        TTestCase{
            .BatchCount = 16,
            .NodeCount = 3,
            .BlockCount = 1024,
            .RequestInBatch = 32,
            .BlockInRequest = 16,
            .Sequentially = true,
            .EnableChunkProber = true,
            .PartiallyThrottling = true,
            .PartiallyBanns = true,
            .BlockSetSubrequestThreshold = 4,
        },
        TTestCase{
            .NodeCount = 3,
            .Sequentially = true,
            .PartialPeerProbingTimeouts = std::vector<std::pair<int, TDuration>>{
                std::make_pair(2, TDuration::Seconds(1)),
            },

        },
        TTestCase{
            .BatchCount = 16,
            .NodeCount = 3,
            .BlockCount = 1024,
            .RequestInBatch = 32,
            .BlockInRequest = 16,
            .Sequentially = true,
            .EnableChunkProber = false,
            .MarkSomeNodesSuspicious = true,
        },
        TTestCase{
            .NodeCount = 3,
            .Sequentially = true,
            .PartialPeerProbingTimeouts = std::vector<std::pair<int, TDuration>>{
                std::make_pair(2, TDuration::Seconds(1)),
            },
        },
        TTestCase{
            .NodeCount = 3,
            .Sequentially = true,
            .PartialPeerProbingTimeouts = std::vector<std::pair<int, TDuration>>{
                std::make_pair(2, TDuration::Seconds(1)),
            },
            .MarkSomeNodesSuspicious = true,
        },
        TTestCase{
            .BatchCount = 16,
            .NodeCount = 3,
            .BlockCount = 1024,
            .RequestInBatch = 32,
            .BlockInRequest = 16,
            .Sequentially = true,
            .EnableChunkProber = true,
            .ProbeResults = {{
                TProbeStatistics{
                    .DiskQueueSize = 1,
                },
                TProbeStatistics{
                    .DiskQueueSize = 10,
                },
                TProbeStatistics{
                    .DiskQueueSize = 100,
                }
            }},
            .SelectedPeers = {{0}}
        },
        TTestCase{
            .BatchCount = 16,
            .NodeCount = 3,
            .BlockCount = 1024,
            .RequestInBatch = 32,
            .BlockInRequest = 16,
            .Sequentially = true,
            .EnableChunkProber = true,
            .ProbeResults = {{
                TProbeStatistics{
                    .DiskQueueSize = 10,
                    .NetQueueSize = 1000,
                },
                TProbeStatistics{
                    .DiskQueueSize = 100,
                    .NetQueueSize = 100,
                },
                TProbeStatistics{
                    .DiskQueueSize = 1000,
                    .NetQueueSize = 1000,
                },
            }},
            .SelectedPeers = {{1}}
        }
    ));

////////////////////////////////////////////////////////////////////////////////

template <class TRequest>
class TForwardedIOFairShareStateTest
    : public ::testing::Test
{ };

using TReadRequestTypes = ::testing::Types<
    NProto::TReqGetBlockSet,
    NProto::TReqGetBlockRange,
    NProto::TReqGetChunkMeta
>;
TYPED_TEST_SUITE(TForwardedIOFairShareStateTest, TReadRequestTypes);

TYPED_TEST(TForwardedIOFairShareStateTest, PreservesSnapshotAndLocalFallback)
{
    auto consumerId = TGuid::Create();
    TClientChunkReadOptions options;
    options.JobIoMeter = New<TJobIoMeter>(TDuration::Hours(1), /*enabled*/ true, consumerId);
    options.JobIoMeter->Account(999);
    options.JobIoMeter->SetIoFairShareWeight(3.5);

    TypeParam directRequest;
    SetRequestReadIOFairShareState(&directRequest, options, /*configuredWeight*/ 2.5);
    ASSERT_TRUE(directRequest.has_io_consumed());
    EXPECT_EQ(directRequest.io_consumed(), 999);
    ASSERT_TRUE(directRequest.has_io_fair_share_weight());
    EXPECT_EQ(directRequest.io_fair_share_weight(), 2.5);
    ASSERT_TRUE(directRequest.has_io_consumer_id());
    EXPECT_EQ(FromProto<TGuid>(directRequest.io_consumer_id()), consumerId);

    for (const auto& state : {
        TForwardedIOFairShareState{
            .IOConsumed = 12345,
            .IOFairShareWeight = 1.25,
            .IOConsumerId = TGuid(/*part0*/ 1, /*part1*/ 2, /*part2*/ 3, /*part3*/ 4),
        },
        TForwardedIOFairShareState{0, 0.0},
        TForwardedIOFairShareState{},
        TForwardedIOFairShareState{12345, std::nullopt},
        TForwardedIOFairShareState{std::nullopt, 1.25},
    }) {
        auto forwardedOptions = options;
        forwardedOptions.ForwardedIOFairShareState = state;
        TypeParam forwardedRequest;
        SetRequestReadIOFairShareState(&forwardedRequest, forwardedOptions, /*configuredWeight*/ 2.5);
        EXPECT_EQ(forwardedRequest.has_io_consumed(), state.IOConsumed.has_value());
        EXPECT_EQ(forwardedRequest.has_io_fair_share_weight(), state.IOFairShareWeight.has_value());
        if (state.IOConsumed) {
            EXPECT_EQ(forwardedRequest.io_consumed(), *state.IOConsumed);
        }
        if (state.IOFairShareWeight) {
            EXPECT_EQ(forwardedRequest.io_fair_share_weight(), *state.IOFairShareWeight);
        }
        EXPECT_EQ(forwardedRequest.has_io_consumer_id(), !state.IOConsumerId.IsEmpty());
        if (!state.IOConsumerId.IsEmpty()) {
            EXPECT_EQ(FromProto<TGuid>(forwardedRequest.io_consumer_id()), state.IOConsumerId);
        }
    }

    TypeParam nextDirectRequest;
    SetRequestReadIOFairShareState(&nextDirectRequest, options, std::nullopt);
    EXPECT_EQ(nextDirectRequest.io_consumed(), 999);
    EXPECT_EQ(nextDirectRequest.io_fair_share_weight(), 3.5);
}

////////////////////////////////////////////////////////////////////////////////

TEST(TReplicationReaderConfigTest, ValidateAdaptiveProbingConfig)
{
    auto config = New<TReplicationReaderConfig>();
    config->PartialPeerProbingTimeouts = std::vector<std::pair<int, TDuration>>{
        std::make_pair(1, TDuration::Seconds(1)),
    };
    config->Postprocess();
    config->PartialPeerProbingTimeouts = std::vector<std::pair<int, TDuration>>{
        std::make_pair(1, TDuration::Seconds(2)),
        std::make_pair(2, TDuration::Seconds(1)),
    };
    config->Postprocess();

    config->PartialPeerProbingTimeouts = std::vector<std::pair<int, TDuration>>{
        std::make_pair(1, TDuration::Seconds(1)),
        std::make_pair(1, TDuration::Seconds(2)),
    };
    EXPECT_THROW(config->Postprocess(), NYT::TErrorException);
    config->PartialPeerProbingTimeouts = std::vector<std::pair<int, TDuration>>{
        std::make_pair(1, TDuration::Seconds(2)),
        std::make_pair(1, TDuration::Seconds(1)),
    };
    EXPECT_THROW(config->Postprocess(), NYT::TErrorException);

    config->PartialPeerProbingTimeouts = std::vector<std::pair<int, TDuration>>{
        std::make_pair(2, TDuration::Seconds(1)),
        std::make_pair(1, TDuration::Seconds(1)),
    };
    EXPECT_THROW(config->Postprocess(), NYT::TErrorException);
    config->PartialPeerProbingTimeouts = std::vector<std::pair<int, TDuration>>{
        std::make_pair(1, TDuration::Seconds(1)),
        std::make_pair(2, TDuration::Seconds(1)),
    };
    EXPECT_THROW(config->Postprocess(), NYT::TErrorException);

    config->PartialPeerProbingTimeouts = std::vector<std::pair<int, TDuration>>{
        std::make_pair(1, TDuration::Seconds(1)),
        std::make_pair(2, TDuration::Seconds(2)),
    };
    EXPECT_THROW(config->Postprocess(), NYT::TErrorException);
}

TEST(TReplicationReaderTest, FailOnUnresolvedNodeId)
{
    auto pool = NConcurrency::CreateThreadPool(4, "Worker");
    auto invoker = pool->GetInvoker();

    auto nodeDirectory = New<NNodeTrackerClient::TNodeDirectory>();
    auto memoryTracker = CreateNodeMemoryTracker(32_MB, New<TNodeMemoryTrackerConfig>(), {});

    std::vector<TIntrusivePtr<TTestDataNodeService>> services;
    THashMap<std::string, IServicePtr> addressToService;

    auto chunkId = NObjectClient::MakeRandomId(
        NObjectClient::EObjectType::Chunk,
        NObjectClient::TCellTag(0xf003));

    TRandomGenerator generator(42);
    auto blocks = CreateBlocks(4, &generator);

    // Add descriptors only for nodes 0 and 1.
    for (int index = 0; index < 2; ++index) {
        auto address = std::string(Format("local:%v", index));
        nodeDirectory->AddDescriptor(
            NNodeTrackerClient::TNodeId(index),
            NNodeTrackerClient::TNodeDescriptor(address));

        auto service = New<TTestDataNodeService>(invoker);
        service->SetChunkBlocks(chunkId, blocks);

        services.push_back(service);
        addressToService[address] = service;
    }

    // But include node 2 in seed replicas without adding its descriptor.
    TChunkReplicaList replicas;
    replicas.emplace_back(NNodeTrackerClient::TNodeId(0), 0);
    replicas.emplace_back(NNodeTrackerClient::TNodeId(1), 1);
    replicas.emplace_back(NNodeTrackerClient::TNodeId(2), 2);

    auto options = New<TRemoteReaderOptions>();
    options->AllowFetchingSeedsFromMaster = false;

    auto channelFactory = CreateTestChannelFactory(
        addressToService,
        THashMap<std::string, IServicePtr>());

    auto connection = CreateConnection(
        std::move(channelFactory),
        {"default"},
        std::move(nodeDirectory),
        /*nodeStatusDirectory*/ nullptr,
        invoker,
        memoryTracker);

    EXPECT_CALL(*connection, CreateNativeClient)
        .WillRepeatedly([&connection, &memoryTracker] (const NApi::NNative::TClientOptions& options) -> NApi::NNative::IClientPtr {
            return New<NApi::NNative::TClient>(connection, options, memoryTracker);
        });
    EXPECT_CALL(*connection, GetPrimaryMasterCellId).Times(testing::AtLeast(1));
    EXPECT_CALL(*connection, GetClusterDirectory).Times(testing::AtLeast(1));
    EXPECT_CALL(*connection, SubscribeReconfigured).Times(testing::AtLeast(1));
    EXPECT_CALL(*connection, UnsubscribeReconfigured).Times(testing::AtLeast(1));
    EXPECT_CALL(*connection, GetPrimaryMasterCellTag).Times(testing::AtLeast(1));
    EXPECT_CALL(*connection, GetSecondaryMasterCellTags).Times(testing::AtLeast(1));

    auto readerHost = CreateChunkReaderHost(connection);

    auto config = New<TReplicationReaderConfig>();
    config->FailOnUnresolvedNodeId = true;
    config->BackoffTimeMultiplier = 1.01;
    config->MinBackoffTime = TDuration::MilliSeconds(1);
    config->MaxBackoffTime = TDuration::MilliSeconds(1);
    config->RetryCount = 1;
    config->PassCount = 1;
    config->Postprocess();

    auto reader = CreateReplicationReader(
        std::move(config),
        std::move(options),
        std::move(readerHost),
        chunkId,
        std::move(replicas));

    IChunkReader::TReadBlocksOptions readBlockOptions;
    auto future = reader->ReadBlocks(readBlockOptions, std::vector<int>{0, 1});

    auto result = WaitFor(future);
    EXPECT_FALSE(result.IsOK());
    EXPECT_TRUE(result.FindMatching(NNodeTrackerClient::EErrorCode::NoSuchNode).has_value());

    pool->Shutdown();
    memoryTracker->ClearTrackers();
}

class TActiveNodeDirectorySynchronizer
    : public NNodeTrackerClient::INodeDirectorySynchronizer
{
public:
    void Start() const override
    { }

    bool IsStarted() const override
    {
        return true;
    }

    TFuture<void> Stop() const override
    {
        return OKFuture;
    }

    TFuture<void> SyncOnce(TDuration /*stalenessThreshold*/) override
    {
        return OKFuture;
    }
};

class TConnectionWithActiveNodeDirectorySynchronizer
    : public TTestConnection
{
public:
    using TTestConnection::TTestConnection;

    const NNodeTrackerClient::INodeDirectorySynchronizerPtr& GetNodeDirectorySynchronizer() override
    {
        return ActiveNodeDirectorySynchronizer_;
    }

private:
    const NNodeTrackerClient::INodeDirectorySynchronizerPtr ActiveNodeDirectorySynchronizer_ =
        New<TActiveNodeDirectorySynchronizer>();
};

class TReplicationReaderNodeDirectoryTest
    : public ::testing::Test
{
protected:
    NConcurrency::IThreadPoolPtr Pool_;
    IInvokerPtr Invoker_;
    NNodeTrackerClient::TNodeDirectoryPtr NodeDirectory_;
    INodeMemoryTrackerPtr MemoryTracker_;
    TChunkId ChunkId_;
    NLogging::TLogger Logger_{"Test"};
    THashMap<std::string, IServicePtr> AddressToService_;
    IChunkReplicaCachePtr ChunkReplicaCache_;

    void SetUp() override
    {
        Pool_ = NConcurrency::CreateThreadPool(4, "Worker");
        Invoker_ = Pool_->GetInvoker();
        NodeDirectory_ = New<NNodeTrackerClient::TNodeDirectory>();
        MemoryTracker_ = CreateNodeMemoryTracker(
            32_MB,
            New<TNodeMemoryTrackerConfig>(),
            /*limits*/ {});
        ChunkId_ = NObjectClient::MakeRandomId(
            NObjectClient::EObjectType::Chunk,
            NObjectClient::TCellTag(0xf003));
    }

    void TearDown() override
    {
        Pool_->Shutdown();
        ChunkReplicaCache_.Reset();
        MemoryTracker_->ClearTrackers();
    }

    TIntrusivePtr<TTestDataNodeService> AddNode(
        NNodeTrackerClient::TNodeId nodeId,
        bool registerInNodeDirectory = true)
    {
        std::string address = Format("local:%v", nodeId);
        if (registerInNodeDirectory) {
            NodeDirectory_->AddDescriptor(nodeId, NNodeTrackerClient::TNodeDescriptor(address));
        }

        auto service = New<TTestDataNodeService>(Invoker_);
        AddressToService_[address] = service;
        return service;
    }

    IChunkReaderPtr CreateReader(
        TChunkReplicaList replicas,
        TReplicationReaderConfigPtr config,
        bool allowFetchingSeedsFromMaster,
        bool activeNodeDirectorySynchronizer = false)
    {
        auto channelFactory = CreateTestChannelFactory(
            AddressToService_,
            THashMap<std::string, IServicePtr>());

        TTestConnectionPtr connection = activeNodeDirectorySynchronizer
            ? New<TConnectionWithActiveNodeDirectorySynchronizer>(
                std::move(channelFactory),
                TNetworkPreferenceList{"default"},
                NodeDirectory_,
                /*nodeStatusDirectory*/ nullptr,
                Invoker_,
                MemoryTracker_)
            : CreateConnection(
                std::move(channelFactory),
                {"default"},
                NodeDirectory_,
                /*nodeStatusDirectory*/ nullptr,
                Invoker_,
                MemoryTracker_);

        EXPECT_CALL(*connection, GetLogger).WillRepeatedly(testing::ReturnRef(Logger_));
        ChunkReplicaCache_ = CreateChunkReplicaCache(
            connection,
            /*profiler*/ {},
            GetNullMemoryUsageTracker());
        EXPECT_CALL(*connection, GetChunkReplicaCache).WillRepeatedly(testing::ReturnRef(ChunkReplicaCache_));
        EXPECT_CALL(*connection, CreateNativeClient)
            .WillRepeatedly([
                weakConnection = MakeWeak(connection),
                memoryTracker = MemoryTracker_
            ] (const NApi::NNative::TClientOptions& options) -> NApi::NNative::IClientPtr {
                auto lockedConnection = weakConnection.Lock();

                YT_VERIFY(lockedConnection);

                return New<NApi::NNative::TClient>(std::move(lockedConnection), options, memoryTracker);
            });
        EXPECT_CALL(*connection, GetPrimaryMasterCellId).Times(testing::AtLeast(1));
        EXPECT_CALL(*connection, GetClusterDirectory).Times(testing::AtLeast(1));
        EXPECT_CALL(*connection, SubscribeReconfigured).Times(testing::AtLeast(1));
        EXPECT_CALL(*connection, UnsubscribeReconfigured).Times(testing::AtLeast(1));
        EXPECT_CALL(*connection, GetPrimaryMasterCellTag).Times(testing::AtLeast(1));
        EXPECT_CALL(*connection, GetSecondaryMasterCellTags).Times(testing::AtLeast(1));

        auto options = New<TRemoteReaderOptions>();
        options->AllowFetchingSeedsFromMaster = allowFetchingSeedsFromMaster;

        config->Postprocess();

        return CreateReplicationReader(
            std::move(config),
            std::move(options),
            CreateChunkReaderHost(connection),
            ChunkId_,
            std::move(replicas));
    }

    static NNodeTrackerClient::NProto::TNodeDirectory MakeProtoNodeDirectory(
        NNodeTrackerClient::TNodeId nodeId)
    {
        NNodeTrackerClient::NProto::TNodeDirectory protoDirectory;
        auto* item = protoDirectory.add_items();
        item->set_node_id(ToProto(nodeId));
        ToProto(
            item->mutable_node_descriptor(),
            NNodeTrackerClient::TNodeDescriptor(std::string(Format("local:%v", nodeId))));
        return protoDirectory;
    }
};

TEST_F(TReplicationReaderNodeDirectoryTest, ProbeBlockSetFetchesNodeDescriptorsForP2PWhenSynchronizerInactive)
{
    TRandomGenerator generator(42);
    auto blocks = CreateBlocks(2, &generator);

    // Nodes 1 and 2 are initial seeds (known in NodeDirectory_).
    // Node 3 is a P2P peer (initially absent from NodeDirectory_).
    auto p2pNodeId = NNodeTrackerClient::TNodeId(3);
    auto p2pService = AddNode(p2pNodeId, /*registerInNodeDirectory*/ false);
    p2pService->SetChunkBlocks(ChunkId_, blocks);

    auto p2pNodeDirectory = MakeProtoNodeDirectory(p2pNodeId);
    std::vector<TIntrusivePtr<TTestDataNodeService>> services;
    TChunkReplicaList replicas;
    for (int index = 0; index < 2; ++index) {
        auto nodeId = NNodeTrackerClient::TNodeId(index + 1);
        auto service = AddNode(nodeId);
        service->SetChunkBlocks(ChunkId_, blocks);
        service->SetProbeP2PPeers({p2pNodeId});
        service->SetExtraNodeDirectory(p2pNodeDirectory);

        services.push_back(service);
        replicas.emplace_back(nodeId, GenericChunkReplicaIndex);
    }

    auto config = New<TReplicationReaderConfig>();
    config->FetchFromPeers = true;
    config->FetchNodeDescriptors = false;
    config->ProbePeerCount = 2;

    auto reader = CreateReader(
        std::move(replicas),
        std::move(config),
        /*allowFetchingSeedsFromMaster*/ false);

    IChunkReader::TReadBlocksOptions readBlockOptions;
    auto readBlocks = WaitFor(reader->ReadBlocks(readBlockOptions, std::vector<int>{0}))
        .ValueOrThrow();
    ASSERT_EQ(readBlocks.size(), 1u);
    EXPECT_EQ(TBlock(blocks[0]).GetOrComputeChecksum(), readBlocks[0].GetOrComputeChecksum());
    EXPECT_TRUE(services[0]->GetLastProbeFetchNodeDescriptors());
    EXPECT_TRUE(services[1]->GetLastProbeFetchNodeDescriptors());
    EXPECT_NE(NodeDirectory_->FindDescriptor(p2pNodeId), nullptr);
    EXPECT_TRUE(p2pService->IsDataRequestCalled());
}

TEST_F(TReplicationReaderNodeDirectoryTest, AllyReplicasWithNodeDescriptorsResolvesRelocatedChunk)
{
    TRandomGenerator generator(42);
    auto blocks = CreateBlocks(2, &generator);

    // Initial seed is node 1 (no longer holds the chunk, but suggests ally replica on node 2).
    auto oldNodeId = NNodeTrackerClient::TNodeId(1);
    auto newNodeId = NNodeTrackerClient::TNodeId(2);
    auto oldService = AddNode(oldNodeId);
    auto newService = AddNode(newNodeId, /*registerInNodeDirectory*/ false);
    newService->SetChunkBlocks(ChunkId_, blocks);

    constexpr auto AllyRevision = NHydra::TRevision(100);
    oldService->SetAllyReplicas(TAllyReplicasInfo::FromChunkReplicas(
        TChunkReplicaList{TChunkReplica(newNodeId, GenericChunkReplicaIndex)},
        AllyRevision));
    oldService->SetExtraNodeDirectory(MakeProtoNodeDirectory(newNodeId));

    auto config = New<TReplicationReaderConfig>();
    config->FailOnUnresolvedNodeId = true;
    config->FetchFromPeers = false;
    config->FetchNodeDescriptors = false;
    config->PassCount = 1;
    config->RetryCount = 2;
    config->BackoffTimeMultiplier = 1.01;
    config->MinBackoffTime = TDuration::MilliSeconds(1);
    config->MaxBackoffTime = TDuration::MilliSeconds(1);

    auto reader = CreateReader(
        TChunkReplicaList{TChunkReplica(oldNodeId, GenericChunkReplicaIndex)},
        std::move(config),
        /*allowFetchingSeedsFromMaster*/ true);

    IChunkReader::TReadBlocksOptions readBlockOptions;
    auto readBlocks = WaitFor(reader->ReadBlocks(readBlockOptions, std::vector<int>{0}))
        .ValueOrThrow();
    ASSERT_EQ(readBlocks.size(), 1u);
    EXPECT_EQ(TBlock(blocks[0]).GetOrComputeChecksum(), readBlocks[0].GetOrComputeChecksum());
    EXPECT_TRUE(oldService->GetLastGetBlockSetFetchNodeDescriptors());
    EXPECT_NE(NodeDirectory_->FindDescriptor(newNodeId), nullptr);
    EXPECT_TRUE(newService->IsDataRequestCalled());
    EXPECT_EQ(
        newService->GetLastGetBlockSetAllyReplicasRevision(),
        std::optional<ui64>(ToProto(AllyRevision)));
}

TEST_F(TReplicationReaderNodeDirectoryTest, AllyReplicasRevisionTracksReplicaCacheEntryLifetime)
{
    TRandomGenerator generator(42);
    auto blocks = CreateBlocks(3, &generator);

    auto newNodeId = NNodeTrackerClient::TNodeId(3);
    constexpr auto AllyRevision = NHydra::TRevision(100);
    auto allyReplicas = TAllyReplicasInfo::FromChunkReplicas(
        TChunkReplicaList{TChunkReplica(newNodeId, GenericChunkReplicaIndex)},
        AllyRevision);
    auto allyNodeDirectory = MakeProtoNodeDirectory(newNodeId);

    std::vector<TIntrusivePtr<TTestDataNodeService>> services;
    TChunkReplicaList replicas;
    for (int index = 0; index < 2; ++index) {
        auto nodeId = NNodeTrackerClient::TNodeId(index + 1);
        auto service = AddNode(nodeId);
        service->SetChunkBlocks(ChunkId_, blocks);
        service->SetAllyReplicas(allyReplicas);
        service->SetExtraNodeDirectory(allyNodeDirectory);

        services.push_back(service);
        replicas.emplace_back(nodeId, GenericChunkReplicaIndex);
    }

    auto config = New<TReplicationReaderConfig>();
    config->FetchFromPeers = false;
    config->ProbePeerCount = 2;

    auto reader = CreateReader(
        std::move(replicas),
        std::move(config),
        /*allowFetchingSeedsFromMaster*/ true);

    IChunkReader::TReadBlocksOptions readBlockOptions;

    WaitFor(reader->ReadBlocks(readBlockOptions, std::vector<int>{0}))
        .ValueOrThrow();
    EXPECT_EQ(ChunkReplicaCache_->FindReplicasRevision(ChunkId_), AllyRevision);

    for (const auto& service : services) {
        service->ResetRecordedAllyReplicasRevisions();
    }

    WaitFor(reader->ReadBlocks(readBlockOptions, std::vector<int>{1}))
        .ValueOrThrow();
    EXPECT_EQ(
        services[0]->GetLastProbeAllyReplicasRevision(),
        std::optional<ui64>(ToProto(AllyRevision)));
    EXPECT_EQ(
        services[1]->GetLastProbeAllyReplicasRevision(),
        std::optional<ui64>(ToProto(AllyRevision)));

    auto firstPeerRevision = services[0]->GetLastGetBlockSetAllyReplicasRevision();
    auto secondPeerRevision = services[1]->GetLastGetBlockSetAllyReplicasRevision();
    EXPECT_TRUE(firstPeerRevision || secondPeerRevision);

    if (firstPeerRevision) {
        EXPECT_EQ(*firstPeerRevision, ToProto(AllyRevision));
    }

    if (secondPeerRevision) {
        EXPECT_EQ(*secondPeerRevision, ToProto(AllyRevision));
    }

    auto cachedFuture = ChunkReplicaCache_->GetReplicas({ChunkId_})[0];
    ChunkReplicaCache_->DiscardReplicas(ChunkId_, cachedFuture);
    ASSERT_FALSE(ChunkReplicaCache_->FindReplicasRevision(ChunkId_));

    for (const auto& service : services) {
        service->ResetRecordedAllyReplicasRevisions();
    }

    WaitFor(reader->ReadBlocks(readBlockOptions, std::vector<int>{2}))
        .ValueOrThrow();
    EXPECT_EQ(services[0]->GetLastProbeAllyReplicasRevision(), std::optional<ui64>(0));
    EXPECT_EQ(services[1]->GetLastProbeAllyReplicasRevision(), std::optional<ui64>(0));
    EXPECT_EQ(ChunkReplicaCache_->FindReplicasRevision(ChunkId_), AllyRevision);
}

TEST_F(TReplicationReaderNodeDirectoryTest, AllyReplicasWithoutNodeDescriptorsSkippedWhenSynchronizerInactive)
{
    TRandomGenerator generator(42);
    auto blocks = CreateBlocks(2, &generator);

    // Simulate an older DataNode returning ally_replicas containing an unknown node id
    // without populating node_directory.
    auto nodeId = NNodeTrackerClient::TNodeId(1);
    auto unknownNodeId = NNodeTrackerClient::TNodeId(99);
    auto service = AddNode(nodeId);
    service->SetChunkBlocks(ChunkId_, blocks);
    service->SetAllyReplicas(TAllyReplicasInfo::FromChunkReplicas(
        TChunkReplicaList{
            TChunkReplica(nodeId, GenericChunkReplicaIndex),
            TChunkReplica(unknownNodeId, GenericChunkReplicaIndex),
        },
        NHydra::TRevision(200)));

    auto config = New<TReplicationReaderConfig>();
    config->FailOnUnresolvedNodeId = true;
    config->FetchFromPeers = false;

    auto reader = CreateReader(
        TChunkReplicaList{TChunkReplica(nodeId, GenericChunkReplicaIndex)},
        std::move(config),
        /*allowFetchingSeedsFromMaster*/ true);

    IChunkReader::TReadBlocksOptions readBlockOptions;
    auto readBlocks = WaitFor(reader->ReadBlocks(readBlockOptions, std::vector<int>{0}))
        .ValueOrThrow();
    ASSERT_EQ(readBlocks.size(), 1u);

    // Unresolvable ally replicas must not be written into ChunkReplicaCache.
    auto cached = ChunkReplicaCache_->FindReplicas({ChunkId_});
    ASSERT_EQ(cached.size(), 1u);
    EXPECT_TRUE(cached[0].IsOK());
    EXPECT_TRUE(cached[0].Value().Replicas.empty());
}

TEST_F(TReplicationReaderNodeDirectoryTest, BatchedGetBlockSetPreservesFetchNodeDescriptorsFlag)
{
    TRandomGenerator generator(42);
    auto blocks = CreateBlocks(3, &generator);

    auto nodeId = NNodeTrackerClient::TNodeId(1);
    auto service = AddNode(nodeId);
    service->SetChunkBlocks(ChunkId_, blocks);
    service->BlockFirstGetBlockSet();

    auto config = New<TReplicationReaderConfig>();
    config->UseReadBlocksBatcher = true;
    config->UseChunkProber = false;
    config->FetchFromPeers = false;
    config->FetchNodeDescriptors = false;

    auto reader = CreateReader(
        TChunkReplicaList{TChunkReplica(nodeId, GenericChunkReplicaIndex)},
        std::move(config),
        /*allowFetchingSeedsFromMaster*/ false,
        /*activeNodeDirectorySynchronizer*/ true);

    auto sessionInvoker = CreateSerializedInvoker(Invoker_);
    auto flushSessionInvoker = [&] {
        // Two hops cover OnGotSeeds -> RequestBlocks -> DoRequestBlocks -> RequestBatcher::GetBlockSet.
        for (int hopIndex = 0; hopIndex < 2; ++hopIndex) {
            WaitFor(BIND([] { })
                .AsyncVia(sessionInvoker)
                .Run())
                .ThrowOnError();
        }
    };

    IChunkReader::TReadBlocksOptions initialOptions;
    initialOptions.SessionInvoker = sessionInvoker;
    initialOptions.FetchNodeDescriptors = false;
    auto futureInitial = reader->ReadBlocks(initialOptions, std::vector<int>{0});

    WaitFor(service->GetFirstGetBlockSetStartedFuture().WithTimeout(TDuration::Seconds(10)))
        .ThrowOnError();

    IChunkReader::TReadBlocksOptions fetchDescriptorsOptions;
    fetchDescriptorsOptions.SessionInvoker = sessionInvoker;
    fetchDescriptorsOptions.FetchNodeDescriptors = true;
    auto futureFetchDescriptors = reader->ReadBlocks(fetchDescriptorsOptions, std::vector<int>{1});
    flushSessionInvoker();

    IChunkReader::TReadBlocksOptions noFetchDescriptorsOptions;
    noFetchDescriptorsOptions.SessionInvoker = sessionInvoker;
    noFetchDescriptorsOptions.FetchNodeDescriptors = false;
    auto futureNoFetchDescriptors = reader->ReadBlocks(noFetchDescriptorsOptions, std::vector<int>{2});
    flushSessionInvoker();

    service->ReleaseFirstGetBlockSet();

    auto firstReadBlocks = WaitFor(futureInitial)
        .ValueOrThrow();
    auto secondReadBlocks = WaitFor(futureFetchDescriptors)
        .ValueOrThrow();
    auto thirdReadBlocks = WaitFor(futureNoFetchDescriptors)
        .ValueOrThrow();

    ASSERT_EQ(firstReadBlocks.size(), 1u);
    ASSERT_EQ(secondReadBlocks.size(), 1u);
    ASSERT_EQ(thirdReadBlocks.size(), 1u);
    EXPECT_EQ(TBlock(blocks[0]).GetOrComputeChecksum(), firstReadBlocks[0].GetOrComputeChecksum());
    EXPECT_EQ(TBlock(blocks[1]).GetOrComputeChecksum(), secondReadBlocks[0].GetOrComputeChecksum());
    EXPECT_EQ(TBlock(blocks[2]).GetOrComputeChecksum(), thirdReadBlocks[0].GetOrComputeChecksum());

    auto recordedRequests = service->GetRecordedGetBlockSetRequests();
    ASSERT_EQ(recordedRequests.size(), 2u);
    EXPECT_EQ(recordedRequests[0].BlockIndexes, (std::vector<int>{0}));
    EXPECT_FALSE(recordedRequests[0].FetchNodeDescriptors);
    EXPECT_EQ(recordedRequests[1].BlockIndexes, (std::vector<int>{1, 2}));
    EXPECT_TRUE(recordedRequests[1].FetchNodeDescriptors);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NChunkClient
