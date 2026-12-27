#include <yt/yt/tests/cpp/test_base/api_test_base.h>

#include <yt/yt/ytlib/chunk_client/data_node_service_proxy.h>
#include <yt/yt/ytlib/chunk_client/public.h>
#include <yt/yt/ytlib/chunk_client/session_id.h>
#include <yt/yt/ytlib/chunk_client/helpers.h>
#include <yt/yt/ytlib/chunk_client/config.h>
#include <yt/yt/ytlib/chunk_client/replication_writer.h>
#include <yt/yt/ytlib/chunk_client/chunk_writer.h>
#include <yt/yt/ytlib/chunk_client/deferred_chunk_meta.h>
#include <yt/yt/ytlib/chunk_client/job_io_meter.h>

#include <yt/yt/ytlib/api/native/config.h>

#include <yt/yt/ytlib/chunk_client/proto/data_node_service.pb.h>
#include <yt/yt/ytlib/chunk_client/proto/chunk_writer_statistics.pb.h>

#include <yt/yt/ytlib/misc/memory_usage_tracker.h>

#include <yt/yt/ytlib/test_framework/test_connection.h>

#include <yt/yt/core/test_framework/framework.h>
#include <yt/yt/core/test_framework/test_proxy_service.h>

#include <yt/yt/core/concurrency/thread_pool.h>

#include <yt/yt/core/misc/random.h>

#include <yt/yt/core/rpc/channel_detail.h>
#include <yt/yt/core/rpc/service_detail.h>

#include <yt/yt/client/api/config.h>

#include <library/cpp/yt/system/proc.h>

#include <atomic>
#include <cerrno>
#include <limits>

namespace NYT::NChunkClient {

using namespace NConcurrency;
using namespace NRpc;

using NYT::ToProto;
using NYT::FromProto;

namespace {

////////////////////////////////////////////////////////////////////////////////

std::vector<TChecksum> BlocksToChecksums(const std::vector<TBlock>& blocks)
{
    std::vector<TChecksum> checksums;
    checksums.reserve(blocks.size());
    for (const auto& block : blocks) {
        checksums.push_back(block.GetOrComputeChecksum());
    }
    return checksums;
}

std::string GenerateRandomString(int size, TRandomGenerator* generator)
{
    std::string result;
    result.reserve(size + sizeof(ui64));
    while (std::ssize(result) < size) {
        ui64 value = generator->Generate<ui64>();
        result += TStringBuf(reinterpret_cast<const char*>(&value), sizeof(value));
    }
    result.resize(size);
    return result;
}

std::vector<TBlock> CreateBlocks(int count, TRandomGenerator* generator)
{
    std::vector<TBlock> blocks;
    blocks.reserve(count);

    for (int index = 0; index < count; index++) {
        int size = 10 + generator->Generate<uint>() % 11;
        blocks.push_back(TBlock(TSharedRef::FromString(GenerateRandomString(size, generator))));
    }

    return blocks;
}

TError MakeTransportTimeoutError()
{
    return TError(NRpc::EErrorCode::TransportError, "Socket read error")
        .With(TError::FromSystem(ETIMEDOUT));
}

class TTransportTimeoutChannel
    : public TChannelWrapper
{
public:
    TTransportTimeoutChannel(IChannelPtr underlyingChannel, std::string method)
        : TChannelWrapper(std::move(underlyingChannel))
        , Method_(std::move(method))
    { }

    IClientRequestControlPtr Send(
        IClientRequestPtr request,
        IClientResponseHandlerPtr responseHandler,
        const TSendOptions& options) override
    {
        if (request->GetMethod() == Method_ && !Failed_.exchange(true)) {
            responseHandler->HandleError(MakeTransportTimeoutError());
            return nullptr;
        }

        return TChannelWrapper::Send(std::move(request), std::move(responseHandler), options);
    }

private:
    const std::string Method_;

    std::atomic<bool> Failed_ = false;
};

class TTransportTimeoutChannelFactory
    : public IChannelFactory
{
public:
    TTransportTimeoutChannelFactory(IChannelFactoryPtr underlyingFactory, std::string method)
        : UnderlyingFactory_(std::move(underlyingFactory))
        , Method_(std::move(method))
    { }

    IChannelPtr CreateChannel(const std::string& address) override
    {
        return New<TTransportTimeoutChannel>(UnderlyingFactory_->CreateChannel(address), Method_);
    }

private:
    const IChannelFactoryPtr UnderlyingFactory_;
    const std::string Method_;
};

std::vector<TChecksum> ChecksumsFromHashMap(const THashMap<int, TBlock>& blocks)
{
    std::vector<TChecksum> checksums(blocks.size());

    for (const auto &[blocksIndex, block] : blocks) {
        checksums[blocksIndex] = block.GetOrComputeChecksum();
    }

    return checksums;
}

////////////////////////////////////////////////////////////////////////////////

struct TControlledFlush
{
    i64 ExpectedPutIOConsumed = 0;
    TPromise<void> Requested = NewPromise<void>();
    TPromise<i64> Reply = NewPromise<i64>();
};

class TTestDataNodeService
    : public TServiceBase
{
public:
    explicit TTestDataNodeService(int throttledBlockCount,
        bool alwaysFail,
        bool netThrottling,
        bool useErrorOnNetThrottling,
        IInvokerPtr invoker)
        : TServiceBase(
            std::move(invoker),
            TDataNodeServiceProxy::GetDescriptor(),
            NLogging::TLogger("Test"))
        , ThrottledBlockCount_(throttledBlockCount)
        , AlwaysFail_(alwaysFail)
        , NetThrottling_(netThrottling)
        , UseErrorOnNetThrottling_(useErrorOnNetThrottling)
    {
        RegisterMethod(RPC_SERVICE_METHOD_DESC(PingSession));
        RegisterMethod(RPC_SERVICE_METHOD_DESC(StartChunk));
        RegisterMethod(RPC_SERVICE_METHOD_DESC(FinishChunk));
        RegisterMethod(RPC_SERVICE_METHOD_DESC(CancelChunk));
        RegisterMethod(RPC_SERVICE_METHOD_DESC(ProbePutBlocks));
        RegisterMethod(RPC_SERVICE_METHOD_DESC(PutBlocks));
        RegisterMethod(RPC_SERVICE_METHOD_DESC(SendBlocks));
        RegisterMethod(RPC_SERVICE_METHOD_DESC(FlushBlocks));
    }

    DECLARE_RPC_SERVICE_METHOD(NChunkClient::NProto, PingSession)
    {
        if (!SessionCanceled_) {
            auto sessionId = FromProto<TSessionId>(request->session_id());
            if (!SessionId_.has_value() || *SessionId_ != sessionId) {
                THROW_ERROR_EXCEPTION(
                    NChunkClient::EErrorCode::NoSuchSession,
                    "Session %v is invalid or expired",
                    sessionId);
            }
        }

        if (UseProbePutBlocks_) {
            if (AlwaysFail_) {
                response->mutable_probe_put_blocks_state()->set_approved_cumulative_block_size(0);
                response->mutable_probe_put_blocks_state()->set_requested_cumulative_block_size(0);
            } else {
                response->mutable_probe_put_blocks_state()->set_approved_cumulative_block_size(
                    GetReportedApprovedCumulativeBlockSize());
                response->mutable_probe_put_blocks_state()->set_requested_cumulative_block_size(MaxCumulativeBlockSize_);
            }
        }

        if (NetThrottling_) {
            response->set_net_throttling(true);
            response->set_net_queue_size(10_KB);
        } else {
            response->set_net_throttling(false);
            response->set_net_queue_size(0);
        }

        context->Reply();
    }

    DECLARE_RPC_SERVICE_METHOD(NChunkClient::NProto, StartChunk)
    {
        YT_VERIFY(!SessionId_.has_value());
        SessionId_ = FromProto<TSessionId>(request->session_id());
        SessionStarted_ = true;

        UseProbePutBlocks_ = request->use_probe_put_blocks();
        response->set_use_probe_put_blocks(request->use_probe_put_blocks());

        UseSendBlocks_ = !request->disable_send_blocks();

        context->Reply();
    }

    DECLARE_RPC_SERVICE_METHOD(NChunkClient::NProto, CancelChunk)
    {
        YT_VERIFY(SessionId_.has_value());
        YT_VERIFY(*SessionId_ == FromProto<TSessionId>(request->session_id()));
        SessionId_ = std::nullopt;
        SessionCanceled_ = true;

        context->Reply();
    }

    DECLARE_RPC_SERVICE_METHOD(NChunkClient::NProto, FinishChunk)
    {
        YT_VERIFY(SessionId_.has_value());
        YT_VERIFY(*SessionId_ == FromProto<TSessionId>(request->session_id()));
        FinishHasIoConsumed_.store(request->has_io_consumed());
        FinishIoConsumerId_.Store(request->has_io_consumer_id() ? FromProto<TGuid>(request->io_consumer_id()) : TGuid());
        if (request->has_io_fair_share_weight()) {
            LastFinishIoFairShareWeight_.store(request->io_fair_share_weight());
        } else {
            LastFinishIoFairShareWeight_.store(-1);
        }
        SessionId_ = std::nullopt;

        *response->mutable_chunk_info() = {};
        if (ReportChunkWriterStatistics_) {
            // With a blob session, all flushed data is accounted before FinishChunk.
            // The full total in its response is also consumed by legacy clients.
            i64 dataBytes = 0;
            if (ReportCumulativeFlushBytes_) {
                dataBytes = request->block_count() * DataBytesPerFlush_;
                if (IOFairShareEnabled_) {
                    EXPECT_GE(request->io_consumed(), dataBytes);
                }
            }
            auto* statistics = response->mutable_chunk_writer_statistics();
            FillChunkWriterStatistics(statistics, dataBytes, MetaBytesPerFinish_);
            if (ReportCumulativeFlushBytes_ && IOFairShareEnabled_) {
                statistics->set_io_consumed(dataBytes + MetaBytesPerFinish_);
            }
        }
        context->Reply();
    }

    DECLARE_RPC_SERVICE_METHOD(NChunkClient::NProto, ProbePutBlocks)
    {
        YT_VERIFY(SessionId_.has_value());
        YT_VERIFY(*SessionId_ == FromProto<TSessionId>(request->session_id()));

        ++ProbePutBlocksCounter_;

        ProbeHasIOConsumed_.store(request->has_io_consumed());
        LastProbeIOFairShareWeight_.store(
            request->has_io_fair_share_weight()
                ? request->io_fair_share_weight()
                : -1.0);

        if (AlwaysFail_) {
            response->mutable_probe_put_blocks_state()->set_approved_cumulative_block_size(0);
        } else {
            MaxCumulativeBlockSize_ = std::max(MaxCumulativeBlockSize_, request->cumulative_block_size());
            response->mutable_probe_put_blocks_state()->set_approved_cumulative_block_size(
                GetReportedApprovedCumulativeBlockSize());
        }
        response->mutable_probe_put_blocks_state()->set_requested_cumulative_block_size(request->cumulative_block_size());

        context->Reply();
    }

    DECLARE_RPC_SERVICE_METHOD(NChunkClient::NProto, PutBlocks)
    {
        YT_VERIFY(SessionId_.has_value());
        YT_VERIFY(*SessionId_ == FromProto<TSessionId>(request->session_id()));

        auto chunkId = FromProto<TSessionId>(request->session_id()).ChunkId;
        int firstBlockIndex = request->first_block_index();
        int blockCount = std::ssize(request->Attachments());
        int lastBlockIndex = firstBlockIndex + blockCount - 1;
        bool populateCache = request->populate_cache();
        bool flushBlocks = request->flush_blocks();
        i64 cumulativeBlockSize = request->cumulative_block_size();

        PutIoConsumerId_.Store(request->has_io_consumer_id() ? FromProto<TGuid>(request->io_consumer_id()) : TGuid());
        if (request->has_io_fair_share_weight()) {
            LastIoFairShareWeight_.store(request->io_fair_share_weight());
        } else {
            LastIoFairShareWeight_.store(-1);
        }

        if (UseProbePutBlocks_) {
            YT_VERIFY(MaxCumulativeBlockSize_ >= cumulativeBlockSize);
        }

        if (!ControlledFlushes_.empty()) {
            EXPECT_EQ(blockCount, 1);
            EXPECT_TRUE(request->has_io_consumed());
            EXPECT_EQ(request->io_consumed(), ControlledFlushes_.at(firstBlockIndex).ExpectedPutIOConsumed);
        }

        auto blocks = GetRpcAttachedBlocks(request, /*validateChecksums*/ false);

        context->AnnotateRequest()
            .With("ChunkId", chunkId)
            .With("Blocks", FormatBlockIndexRange(firstBlockIndex, lastBlockIndex))
            .With("PopulateCache", populateCache)
            .With("FlushBlocks", flushBlocks)
            .With("CumulativeBlockSize", cumulativeBlockSize);

        auto putBlocksCount = ++PutBlocksCounter_;
        if (AlwaysFail_ || putBlocksCount % ThrottledBlockCount_ != 0) {
            context->Reply(TError(
                NChunkClient::EErrorCode::WriteThrottlingActive,
                "Write throttling active"));
            return;
        }

        for (int i = firstBlockIndex; i < firstBlockIndex + std::ssize(blocks); i++) {
            YT_VERIFY(!LocalBlocks_.contains(i));
            YT_VERIFY(!IsBlockFlushed_.contains(i));

            LocalBlocks_[i] = blocks[i - firstBlockIndex];
            IsBlockFlushed_[i] = false;
        }

        context->Reply();
    }

    DECLARE_RPC_SERVICE_METHOD(NChunkClient::NProto, SendBlocks)
    {
        YT_VERIFY(SessionId_.has_value());
        YT_VERIFY(*SessionId_ == FromProto<TSessionId>(request->session_id()));

        ++SendBlocksCounter_;

        auto chunkId = FromProto<TSessionId>(request->session_id()).ChunkId;
        int firstBlockIndex = request->first_block_index();
        int blockCount = request->block_count();
        int lastBlockIndex = firstBlockIndex + blockCount - 1;
        i64 cumulativeBlockSize = request->cumulative_block_size();
        auto targetDescriptor = FromProto<NNodeTrackerClient::TNodeDescriptor>(request->target_descriptor());

        context->AnnotateRequest()
            .With("ChunkId", chunkId)
            .With("Blocks", FormatBlockIndexRange(firstBlockIndex, lastBlockIndex))
            .With("CumulativeBlockSize", cumulativeBlockSize)
            .With("Target", targetDescriptor);

        if (NetThrottling_) {
            if (UseErrorOnNetThrottling_) {
                context->Reply(TError(
                    NChunkClient::EErrorCode::WriteThrottlingActive,
                    "Write throttling active"));
                return;
            } else {
                response->set_net_throttling(true);
                response->set_net_queue_size(10_KB);
                context->Reply();
            }
            return;
        }

        auto channelFactory = ChannelFactory_.Lock();
        YT_VERIFY(channelFactory);
        auto channel = channelFactory->CreateChannel(targetDescriptor.GetDefaultAddress());
        TDataNodeServiceProxy proxy(channel);
        auto req = proxy.PutBlocks();
        req->SetResponseHeavy(true);
        req->SetMultiplexingBand(EMultiplexingBand::Heavy);
        ToProto(req->mutable_session_id(), *SessionId_);
        req->set_first_block_index(firstBlockIndex);
        req->set_cumulative_block_size(cumulativeBlockSize);
        if (request->has_io_fair_share_weight()) {
            req->set_io_fair_share_weight(request->io_fair_share_weight());
        }
        if (request->has_io_consumer_id()) {
            *req->mutable_io_consumer_id() = request->io_consumer_id();
        }

        std::vector<TBlock> blocks;
        blocks.reserve(blockCount);
        for (int blockIndex = firstBlockIndex; blockIndex < firstBlockIndex + blockCount; ++blockIndex) {
            auto it = LocalBlocks_.find(blockIndex);
            YT_VERIFY(it != LocalBlocks_.end());
            blocks.push_back(it->second);
        }
        SetRpcAttachedBlocks(req, blocks);

        req->Invoke()
            .Subscribe(BIND([=] (const TDataNodeServiceProxy::TErrorOrRspPutBlocksPtr& errorOrRsp) {
                if (errorOrRsp.IsOK()) {
                    response->set_close_demanded(errorOrRsp.Value()->close_demanded());
                    context->Reply();
                } else {
                    context->Reply(TError(
                        NChunkClient::EErrorCode::SendBlocksFailed,
                        "Error putting blocks to %v",
                        targetDescriptor.GetDefaultAddress())
                        .With(errorOrRsp));
                }
            }));
    }

    DECLARE_RPC_SERVICE_METHOD(NChunkClient::NProto, FlushBlocks)
    {
        YT_VERIFY(SessionId_.has_value());
        YT_VERIFY(*SessionId_ == FromProto<TSessionId>(request->session_id()));

        auto blockIndex = request->block_index();

        for (int i = 0; i <= blockIndex; i++) {
            auto it = IsBlockFlushed_.find(i);
            YT_VERIFY(it != IsBlockFlushed_.end());

            it->second = true;
        }

        if (!ControlledFlushes_.empty()) {
            const auto& flush = ControlledFlushes_.at(blockIndex);
            // Mark each processed response in the client's statistics, even when the byte delta is zero.
            auto* statistics = response->mutable_chunk_writer_statistics();
            FillChunkWriterStatistics(statistics, /*dataBytes*/ 0, /*metaBytes*/ 0);
            statistics->set_data_io_write_requests(1);
            flush.Requested.Set();
            context->ReplyFrom(flush.Reply.ToFuture().Apply(BIND([context] (i64 cumulativeIOConsumed) {
                context->Response().set_cumulative_io_consumed(cumulativeIOConsumed);
            })));
            return;
        }

        if (ReportChunkWriterStatistics_) {
            if (ReportCumulativeFlushBytes_) {
                if (IOFairShareEnabled_) {
                    auto bytes = (blockIndex + 1) * DataBytesPerFlush_;
                    response->set_cumulative_io_consumed(bytes);
                }
            } else {
                FillChunkWriterStatistics(response->mutable_chunk_writer_statistics(), DataBytesPerFlush_, /*metaBytes*/ 0);
            }
        }

        context->Reply();
    }

    void SetChannelFactory(TIntrusivePtr<IChannelFactory> channelFactory)
    {
        ChannelFactory_ = channelFactory;
    }

    bool GetSessionCanceled() const
    {
        return SessionCanceled_;
    }

    std::vector<TChecksum> GetBlockChecksums() const
    {
        return ChecksumsFromHashMap(LocalBlocks_);
    }

    bool GetAllBlocksFlushed() const
    {
        return std::all_of(LocalBlocks_.begin(), LocalBlocks_.end(), [this] (const auto& pair) {
            auto it = IsBlockFlushed_.find(pair.first);
            YT_VERIFY(it != IsBlockFlushed_.end());
            return it->second;
        });
    }

    bool GetSessionStarted() const
    {
        return SessionStarted_;
    }

    bool GetUseSendBlocks() const
    {
        return UseSendBlocks_;
    }

    int GetSendBlocksCount() const
    {
        return SendBlocksCounter_;
    }

    int GetProbePutBlocksCount() const
    {
        return ProbePutBlocksCounter_.load();
    }

    int GetPutBlocksCount() const
    {
        return PutBlocksCounter_.load();
    }

    void SetProbePutBlocksApprovalThreshold(std::optional<i64> threshold)
    {
        ProbePutBlocksApprovalThreshold_ = threshold.value_or(std::numeric_limits<i64>::max());
    }

    void SetReportChunkWriterStatistics(i64 dataBytesPerFlush, i64 metaBytesPerFinish, bool cumulative)
    {
        ReportChunkWriterStatistics_ = true;
        ReportCumulativeFlushBytes_ = cumulative;
        DataBytesPerFlush_ = dataBytesPerFlush;
        MetaBytesPerFinish_ = metaBytesPerFinish;
    }

    void SetIOFairShareEnabled(bool ioFairShareEnabled)
    {
        IOFairShareEnabled_ = ioFairShareEnabled;
    }

    void SetControlledFlushes(std::vector<TControlledFlush> flushes)
    {
        ControlledFlushes_ = std::move(flushes);
    }

    i64 GetReportedWriterBytes() const
    {
        return ReportedWriterBytes_.load();
    }

    double GetLastIoFairShareWeight() const
    {
        return LastIoFairShareWeight_.load();
    }

    bool GetFinishHasIoConsumed() const
    {
        return FinishHasIoConsumed_.load();
    }

    TGuid GetFinishIoConsumerId() const
    {
        return FinishIoConsumerId_.Load();
    }

    TGuid GetPutIoConsumerId() const
    {
        return PutIoConsumerId_.Load();
    }

    double GetLastFinishIoFairShareWeight() const
    {
        return LastFinishIoFairShareWeight_.load();
    }

    bool GetProbeHasIOConsumed() const
    {
        return ProbeHasIOConsumed_.load();
    }

    double GetLastProbeIOFairShareWeight() const
    {
        return LastProbeIOFairShareWeight_.load();
    }

private:
    const int ThrottledBlockCount_;
    const bool AlwaysFail_;
    const bool NetThrottling_;

    std::atomic<int> ProbePutBlocksCounter_ = 0;
    std::atomic<int> PutBlocksCounter_ = 0;
    int SendBlocksCounter_ = 0;
    bool UseSendBlocks_ = true;

    std::optional<TSessionId> SessionId_;
    bool SessionStarted_ = false;
    bool SessionCanceled_ = false;
    bool UseProbePutBlocks_ = false;
    bool UseErrorOnNetThrottling_ = true;
    i64 MaxCumulativeBlockSize_ = 0;
    std::atomic<i64> ProbePutBlocksApprovalThreshold_ = std::numeric_limits<i64>::max();

    std::vector<TControlledFlush> ControlledFlushes_;
    bool ReportChunkWriterStatistics_ = false;
    bool ReportCumulativeFlushBytes_ = false;
    bool IOFairShareEnabled_ = true;
    i64 DataBytesPerFlush_ = 0;
    i64 MetaBytesPerFinish_ = 0;
    std::atomic<i64> ReportedWriterBytes_ = 0;
    std::atomic<double> LastIoFairShareWeight_ = -1;
    std::atomic<bool> FinishHasIoConsumed_ = false;
    TAtomicObject<TGuid> FinishIoConsumerId_;
    TAtomicObject<TGuid> PutIoConsumerId_;
    std::atomic<double> LastFinishIoFairShareWeight_ = -1;
    std::atomic<bool> ProbeHasIOConsumed_ = false;
    std::atomic<double> LastProbeIOFairShareWeight_ = -1.0;

    // Weak Pointer because of circular dependency
    TWeakPtr<IChannelFactory> ChannelFactory_ = nullptr;
    THashMap<int, TBlock> LocalBlocks_;
    THashMap<int, bool> IsBlockFlushed_;

    i64 GetReportedApprovedCumulativeBlockSize() const
    {
        return MaxCumulativeBlockSize_ > ProbePutBlocksApprovalThreshold_.load()
            ? 0
            : MaxCumulativeBlockSize_;
    }

    void FillChunkWriterStatistics(NProto::TChunkWriterStatistics* statistics, i64 dataBytes, i64 metaBytes)
    {
        statistics->set_data_bytes_written_to_disk(dataBytes);
        statistics->set_data_io_write_requests(0);
        statistics->set_meta_bytes_written_to_disk(metaBytes);
        statistics->set_meta_io_write_requests(0);
        statistics->set_meta_io_sync_requests(0);
        ReportedWriterBytes_.fetch_add(dataBytes + metaBytes);
    }
};

////////////////////////////////////////////////////////////////////////////////

struct TWriterTestCase
{
    bool UseProbePutBlocks = false;
    bool UseSendBlocks = true;
    int ReplicationFactor = 3;
    int NodeCount = 3;
    int BlockCount = 10;
    int ThrottledBlockCount = 1;
    std::set<int> NetThrottlingNodes;
    std::set<int> ThrottlingNodes;
    std::set<int> FailedNodes;
    std::optional<double> IoFairShareWeight;
    std::optional<double> JobIoFairShareWeight;
    bool AttachJobIoMeter = false;
    bool EnableJobIoStatistics = true;
    bool ReportCumulativeFlushBytes = false;
    bool IOFairShareEnabled = true;
    std::optional<i64> GroupSize;
    i64 FirstFlushTotal = 0;
    bool RetryOnTransportTimeout = false;
    std::optional<std::string> TransportTimeoutMethod;
};

////////////////////////////////////////////////////////////////////////////////

} // namespace

class TReplicationWriterTest
    : public ::testing::Test
    , public ::testing::WithParamInterface<TWriterTestCase>
{
public:
    std::vector<NNodeTrackerClient::TNodeDescriptor> NodeDescriptors;
    std::vector<TIntrusivePtr<TTestDataNodeService>> Services;
    std::vector<TBlock> GeneratedBlocks;
    IChunkWriterPtr Writer;
    TTestConnectionPtr Connection;
    TActionQueuePtr ActionQueue;
    IInvokerPtr Invoker;
    TIntrusivePtr<NNodeTrackerClient::TNodeDirectory> NodeDirectory;
    INodeMemoryTrackerPtr MemoryTracker;

    void SetUp() override
    {
        auto testCase = GetParam();

        auto useProbePutBlocks = testCase.UseProbePutBlocks;
        auto replicationFactor = testCase.ReplicationFactor;
        auto blockCount = testCase.BlockCount;
        auto nodeCount = testCase.NodeCount;
        int throttledBlockCount = testCase.ThrottledBlockCount;
        std::set<int> netThrottlingNodes = testCase.NetThrottlingNodes;
        std::set<int> throttlingNodes = testCase.ThrottlingNodes;
        std::set<int> failedNodes = testCase.FailedNodes;

        ActionQueue = New<TActionQueue>();
        Invoker = CreateSerializedInvoker(ActionQueue->GetInvoker());
        NodeDirectory = New<NNodeTrackerClient::TNodeDirectory>();
        MemoryTracker = CreateNodeMemoryTracker(32_MB, New<TNodeMemoryTrackerConfig>(), {});

        NodeDescriptors.reserve(nodeCount);

        THashMap<std::string, IServicePtr> addressToService;

        auto chunkId = NObjectClient::MakeRandomId(NObjectClient::EObjectType::Chunk, NObjectClient::TCellTag(0xf003));

        TRandomGenerator generator(42);
        GeneratedBlocks = CreateBlocks(blockCount, &generator);
        EXPECT_EQ(std::ssize(GeneratedBlocks), blockCount);

        TChunkReplicaWithMediumList replicaList;

        for (int index = 0; index < nodeCount; ++index) {
            auto address = std::string(Format("local:%v", index));
            NodeDescriptors.push_back(NNodeTrackerClient::TNodeDescriptor(address));
            NodeDirectory->AddDescriptor(
                NNodeTrackerClient::TNodeId(index),
                NodeDescriptors.back());

            Services.push_back(New<TTestDataNodeService>(throttlingNodes.contains(index) ? throttledBlockCount : 1,
                    failedNodes.contains(index),
                    netThrottlingNodes.contains(index),
                    false,
                    Invoker));

            addressToService[address] = Services.back();

            replicaList.push_back(TChunkReplicaWithMedium(NNodeTrackerClient::TNodeId(index), index, AllMediaIndex));
        }

        auto options = New<TRemoteWriterOptions>();
        options->MediumName = "test_medium";
        options->PlacementId = TGuid::Create();

        auto channelFactory = CreateTestChannelFactory(addressToService, THashMap<std::string, IServicePtr>());

        for (const auto& service : Services) {
            service->SetChannelFactory(channelFactory.Get());
        }

        IChannelFactoryPtr clientChannelFactory = std::move(channelFactory);
        if (testCase.TransportTimeoutMethod) {
            clientChannelFactory = New<TTransportTimeoutChannelFactory>(
                std::move(clientChannelFactory),
                *testCase.TransportTimeoutMethod);
        }

        Connection = CreateConnection(
            std::move(clientChannelFactory),
            {"default"},
            NodeDirectory,
            /*nodeStatusDirectory*/ nullptr,
            Invoker,
            MemoryTracker);

        EXPECT_CALL(*Connection, CreateNativeClient).WillRepeatedly([this] (const NApi::NNative::TClientOptions& options) -> NApi::NNative::IClientPtr
            {
                return New<NApi::NNative::TClient>(Connection, options, MemoryTracker);
            });
        EXPECT_CALL(*Connection, GetPrimaryMasterCellId).Times(testing::AtLeast(1));
        EXPECT_CALL(*Connection, GetClusterDirectory).Times(testing::AtLeast(1));
        EXPECT_CALL(*Connection, SubscribeReconfigured).Times(testing::AtLeast(1));
        EXPECT_CALL(*Connection, UnsubscribeReconfigured).Times(testing::AtLeast(1));
        EXPECT_CALL(*Connection, GetPrimaryMasterCellTag).Times(testing::AtLeast(1));
        EXPECT_CALL(*Connection, GetSecondaryMasterCellTags).Times(testing::AtLeast(1));

        auto client = Connection->CreateNativeClient(NApi::NNative::TClientOptions::FromUser("test_user"));

        auto config = New<TReplicationWriterConfig>();
        config->NodePingPeriod = TDuration::Seconds(1);
        config->ProbePutBlocksTimeout = TDuration::Seconds(5);
        config->UseProbePutBlocks = useProbePutBlocks;
        config->MinUploadReplicationFactor = replicationFactor;
        config->UploadReplicationFactor = nodeCount;
        config->UseSendBlocks = testCase.UseSendBlocks;
        config->IoFairShareWeight = testCase.IoFairShareWeight;
        config->GroupSize = testCase.GroupSize.value_or(config->GroupSize);
        config->NodeChannel = New<TRetryingChannelConfig>();
        config->NodeChannel->RetryAttempts = 5;
        config->RetryOnTransportTimeout = testCase.RetryOnTransportTimeout;

        TChunkReplicaWithMediumList replicasPerMedium;
        for (int node = 0; node < nodeCount; ++node) {
            replicasPerMedium.push_back(TChunkReplicaWithMedium(NNodeTrackerClient::TNodeId(node), GenericChunkReplicaIndex, AllMediaIndex));
        }

        Writer = CreateReplicationWriter(
            std::move(config),
            std::move(options),
            TSessionId{chunkId, 0},
            replicasPerMedium,
            client,
            "localhost:100");
    }

    void TearDown() override
    {
        ActionQueue->Shutdown();
        MemoryTracker->ClearTrackers();
        MemoryTracker = nullptr;
        NodeDirectory = nullptr;
        Invoker = nullptr;
        ActionQueue = nullptr;
        Connection = nullptr;
        Writer = nullptr;
        GeneratedBlocks.clear();
        Services.clear();
        NodeDescriptors.clear();
    }
};

TEST_P(TReplicationWriterTest, WriteTest)
{
    auto testCase = GetParam();

    std::set<int> failedNodes = testCase.FailedNodes;

    IChunkWriter::TWriteBlocksOptions writeOptions;
    TWorkloadDescriptor workloadDescriptor;

    Writer->Open()
        .Apply(BIND([&] {
            EXPECT_TRUE(Writer->WriteBlocks(writeOptions, workloadDescriptor, GeneratedBlocks));
            return Writer->GetReadyEvent();
        }))
        .Apply(BIND([&] {
            auto deferredMeta = New<TDeferredChunkMeta>();
            deferredMeta->set_type(0);
            deferredMeta->set_format(0);
            *deferredMeta->mutable_extensions() = {};
            return Writer->Close({}, {}, deferredMeta);
        }))
        .BlockingWait(TDuration::Seconds(120));

    auto blockChecksums = BlocksToChecksums(GeneratedBlocks);

    EXPECT_TRUE(std::all_of(Services.begin(), Services.end(), [] (auto service) { return service->GetSessionStarted(); }));

    for (int i = 0; i < std::ssize(Services); ++i) {
        if (!failedNodes.contains(i)) {
            EXPECT_FALSE(Services[i]->GetSessionCanceled());
        }
    }

    for (int i = 0; i < std::ssize(Services); ++i) {
        if (!failedNodes.contains(i)) {
            EXPECT_TRUE(Services[i]->GetAllBlocksFlushed());
        }
    }

    for (int i = 0; i < std::ssize(Services); ++i) {
        if (!failedNodes.contains(i)) {
            EXPECT_EQ(Services[i]->GetBlockChecksums(), blockChecksums);
        }
    }
}

TEST_P(TReplicationWriterTest, CancelTest)
{
    IChunkWriter::TWriteBlocksOptions writeOptions;
    TWorkloadDescriptor workloadDescriptor;

    Writer->Open()
        .Apply(BIND([&] {
            EXPECT_TRUE(Writer->WriteBlocks(writeOptions, workloadDescriptor, GeneratedBlocks));
            return Writer->GetReadyEvent();
        }))
        .Apply(BIND([&] {
            return Writer->Cancel();
        }))
        .BlockingWait(TDuration::Seconds(60));

    EXPECT_TRUE(std::all_of(Services.begin(), Services.end(), [] (auto service) { return service->GetSessionCanceled(); }));
}

INSTANTIATE_TEST_SUITE_P(
    TReplicationWriterTest,
    TReplicationWriterTest,
    ::testing::Values(
        TWriterTestCase{
            .ReplicationFactor = 1,
            .NodeCount = 1,
            .BlockCount = 1024,
        },
        TWriterTestCase{
            .ReplicationFactor = 2,
            .NodeCount = 2,
            .BlockCount = 1024,
        },
        TWriterTestCase{
            .ReplicationFactor = 3,
            .NodeCount = 3,
            .BlockCount = 1024,
        },
        TWriterTestCase{
            .UseProbePutBlocks = true,
            .ReplicationFactor = 3,
            .NodeCount = 3,
            .BlockCount = 1024,
        },
        TWriterTestCase{
            .ReplicationFactor = 4,
            .NodeCount = 4,
            .BlockCount = 1024,
        },
        TWriterTestCase{
            .ReplicationFactor = 5,
            .NodeCount = 5,
            .BlockCount = 1024,
        },
        TWriterTestCase{
            .ReplicationFactor = 3,
            .NodeCount = 3,
            .BlockCount = 1024,
            .ThrottledBlockCount = 2,
            .ThrottlingNodes = {1, 2},
        },
        TWriterTestCase{
            .ReplicationFactor = 3,
            .NodeCount = 3,
            .BlockCount = 1024,
            .ThrottledBlockCount = 5,
            .ThrottlingNodes = {0, 3},
        },
        TWriterTestCase{
            .UseProbePutBlocks = true,
            .ReplicationFactor = 3,
            .NodeCount = 5,
            .BlockCount = 1024,
            .FailedNodes = {0, 3},
        },
        TWriterTestCase{
            .UseProbePutBlocks = true,
            .ReplicationFactor = 2,
            .NodeCount = 5,
            .BlockCount = 1024,
            .FailedNodes = {2, 3, 4},
        },
        TWriterTestCase{
            .ReplicationFactor = 3,
            .NodeCount = 3,
            .BlockCount = 1024,
            .NetThrottlingNodes = {0, 1, 2},
        },
        TWriterTestCase{
            .ReplicationFactor = 5,
            .NodeCount = 5,
            .BlockCount = 1024,
            .NetThrottlingNodes = {0, 1, 2},
        }
        // ReplicationWriter doesn't handle failing nodes properly yet without probing
        // TWriterTestCase{
        //     .ReplicationFactor = 3,
        //     .NodeCount = 5,
        //     .BlockCount = 1024,
        //     .FailedNodes = {0, 3},
        // },
        // TWriterTestCase{
        //     .ReplicationFactor = 2,
        //     .NodeCount = 5,
        //     .BlockCount = 1024,
        //     .FailedNodes = {2, 3, 4},
        // }
    ));

////////////////////////////////////////////////////////////////////////////////

class TReplicationWriterApprovalDecreaseTest
    : public TReplicationWriterTest
{ };

TEST_P(TReplicationWriterApprovalDecreaseTest, ProbePutBlocksAllowsLowerApproval)
{
    const auto groupSize = New<TReplicationWriterConfig>()->GroupSize;

    auto firstBlock = TBlock(TSharedRef::FromString(std::string(groupSize, 'a')));
    auto secondBlock = TBlock(TSharedRef::FromString(std::string(groupSize, 'b')));
    Services[0]->SetProbePutBlocksApprovalThreshold(firstBlock.Size());

    IChunkWriter::TWriteBlocksOptions writeOptions;
    TWorkloadDescriptor workloadDescriptor;

    WaitFor(Writer->Open())
        .ThrowOnError();

    EXPECT_TRUE(Writer->WriteBlock(writeOptions, workloadDescriptor, firstBlock));
    WaitForPredicate([&] {
        return Services[0]->GetPutBlocksCount() == 1;
    });

    EXPECT_TRUE(Writer->WriteBlock(writeOptions, workloadDescriptor, secondBlock));
    WaitForPredicate([&] {
        return Services[0]->GetProbePutBlocksCount() >= 2;
    });

    // The second probe reports the new requested size but lowers the approval to zero.
    // The writer must wait for some time before probing again.
    TDelayedExecutor::WaitForDuration(TDuration::MilliSeconds(100));
    EXPECT_EQ(Services[0]->GetProbePutBlocksCount(), 2);

    // After some time, we can process requests again.
    Services[0]->SetProbePutBlocksApprovalThreshold(std::nullopt);
    WaitForPredicate([&] {
        return Services[0]->GetPutBlocksCount() >= 2;
    });

    WaitFor(Writer->Cancel())
        .ThrowOnError();
}

INSTANTIATE_TEST_SUITE_P(
    TReplicationWriterApprovalDecreaseTest,
    TReplicationWriterApprovalDecreaseTest,
    ::testing::Values(TWriterTestCase{
        .UseProbePutBlocks = true,
        .ReplicationFactor = 1,
        .NodeCount = 1,
        .BlockCount = 2,
    }));

////////////////////////////////////////////////////////////////////////////////

class TUseSendBlocksWriterTest
    : public TReplicationWriterTest
{ };

TEST_P(TUseSendBlocksWriterTest, WriteTest)
{
    auto blockChecksums = BlocksToChecksums(GeneratedBlocks);

    IChunkWriter::TWriteBlocksOptions writeOptions;
    TWorkloadDescriptor workloadDescriptor;

    Writer->Open()
        .Apply(BIND([&] {
            EXPECT_TRUE(Writer->WriteBlocks(writeOptions, workloadDescriptor, GeneratedBlocks));
            return Writer->GetReadyEvent();
        }))
        .Apply(BIND([&] {
            auto deferredMeta = New<TDeferredChunkMeta>();
            deferredMeta->set_type(0);
            deferredMeta->set_format(0);
            *deferredMeta->mutable_extensions() = {};
            return Writer->Close({}, {}, deferredMeta);
        }))
        .BlockingWait(TDuration::Seconds(120));

    for (const auto& service : Services) {
        EXPECT_FALSE(service->GetUseSendBlocks())
            << "use_send_blocks=false must be propagated to every node session via StartChunk RPC";
        EXPECT_EQ(service->GetSendBlocksCount(), 0)
            << "SendBlocks must not be called when UseSendBlocks is false";
        EXPECT_EQ(service->GetBlockChecksums(), blockChecksums)
            << "all blocks must be delivered correctly via PutBlocks";
    }
}

INSTANTIATE_TEST_SUITE_P(
    TUseSendBlocksWriterTest,
    TUseSendBlocksWriterTest,
    ::testing::Values(
        TWriterTestCase{
            .UseSendBlocks = false,
            .ReplicationFactor = 3,
            .NodeCount = 3,
            .BlockCount = 1024,
        },
        TWriterTestCase{
            .UseSendBlocks = false,
            .ReplicationFactor = 1,
            .NodeCount = 1,
            .BlockCount = 1024,
        }
    ));

////////////////////////////////////////////////////////////////////////////////

class TJobIoMeterWriterTest
    : public TReplicationWriterTest
{ };

TEST_P(TJobIoMeterWriterTest, AccountsWrittenBytes)
{
    constexpr i64 DataBytesPerFlush = 100;
    constexpr i64 MetaBytesPerFinish = 50;

    for (const auto& service : Services) {
        service->SetReportChunkWriterStatistics(
            DataBytesPerFlush,
            MetaBytesPerFinish,
            GetParam().ReportCumulativeFlushBytes);
        service->SetIOFairShareEnabled(GetParam().IOFairShareEnabled);
    }

    auto consumerId = TGuid::Create();
    auto jobIoMeter = New<TJobIoMeter>(TDuration::Hours(1), /*enabled*/ true, consumerId);

    IChunkWriter::TWriteBlocksOptions writeOptions;
    writeOptions.ClientOptions.JobIoMeter = jobIoMeter;
    TWorkloadDescriptor workloadDescriptor;

    Writer->Open()
        .Apply(BIND([&] {
            EXPECT_TRUE(Writer->WriteBlocks(writeOptions, workloadDescriptor, GeneratedBlocks));
            return Writer->GetReadyEvent();
        }))
        .Apply(BIND([&] {
            auto deferredMeta = New<TDeferredChunkMeta>();
            deferredMeta->set_type(0);
            deferredMeta->set_format(0);
            *deferredMeta->mutable_extensions() = {};
            return Writer->Close(writeOptions, {}, deferredMeta);
        }))
        .BlockingWait(TDuration::Seconds(120));

    i64 expectedBytes = 0;
    for (const auto& service : Services) {
        expectedBytes += service->GetReportedWriterBytes();
    }

    // The meter must accumulate exactly the disk-write bytes reported as io_consumed.
    // Legacy data nodes and locations without I/O fair share do not report it.
    auto expectedIoConsumed = GetParam().ReportCumulativeFlushBytes && GetParam().IOFairShareEnabled
        ? expectedBytes
        : 0;

    EXPECT_GT(expectedBytes, 0);
    EXPECT_EQ(jobIoMeter->GetIoConsumedInWindow(), expectedIoConsumed);
    const auto& statistics = writeOptions.ClientOptions.ChunkWriterStatistics;
    EXPECT_EQ(statistics->DataBytesWrittenToDisk.load() + statistics->MetaBytesWrittenToDisk.load(), expectedBytes);
    EXPECT_EQ(statistics->IOConsumed.load(), expectedIoConsumed);

    for (const auto& service : Services) {
        EXPECT_TRUE(service->GetFinishHasIoConsumed());
        EXPECT_EQ(service->GetFinishIoConsumerId(), consumerId);
        EXPECT_EQ(service->GetPutIoConsumerId(), consumerId);
        if (GetParam().UseProbePutBlocks) {
            EXPECT_TRUE(service->GetProbeHasIOConsumed());
        }
    }
}

INSTANTIATE_TEST_SUITE_P(
    TJobIoMeterWriterTest,
    TJobIoMeterWriterTest,
    ::testing::Values(
        TWriterTestCase{
            .ReplicationFactor = 1,
            .NodeCount = 1,
            .BlockCount = 16,
        },
        TWriterTestCase{
            .ReplicationFactor = 3,
            .NodeCount = 3,
            .BlockCount = 16,
            .ReportCumulativeFlushBytes = true,
        },
        TWriterTestCase{
            .ReplicationFactor = 3,
            .NodeCount = 3,
            .BlockCount = 16,
            .ReportCumulativeFlushBytes = true,
            .IOFairShareEnabled = false,
        },
        TWriterTestCase{
            .UseProbePutBlocks = true,
            .ReplicationFactor = 1,
            .NodeCount = 1,
            .BlockCount = 16,
        }));

////////////////////////////////////////////////////////////////////////////////

class TJobIoMeterFlushOrderTest
    : public TReplicationWriterTest
{ };

TEST_P(TJobIoMeterFlushOrderTest, AccountsDelayedFirstFlushOnce)
{
    constexpr i64 DataBytesPerBlock = 50;
    constexpr i64 MetaBytes = 7;
    const auto timeout = TDuration::Seconds(30);
    const std::vector<TControlledFlush> flushes = {
        {.ExpectedPutIOConsumed = 0},
        {.ExpectedPutIOConsumed = 0},
        {.ExpectedPutIOConsumed = 100},
        {.ExpectedPutIOConsumed = 100},
        {.ExpectedPutIOConsumed = 150},
    };
    ASSERT_EQ(GeneratedBlocks.size(), flushes.size());
    ASSERT_EQ(Services.size(), 1u);
    Services.front()->SetControlledFlushes(flushes);
    Services.front()->SetReportChunkWriterStatistics(DataBytesPerBlock, MetaBytes, /*cumulative*/ true);

    IChunkWriter::TWriteBlocksOptions options;
    auto meter = New<TJobIoMeter>(TDuration::Hours(1), /*enabled*/ true);
    options.ClientOptions.JobIoMeter = meter;
    const auto& statistics = options.ClientOptions.ChunkWriterStatistics;

    auto writeBlock = [&] (int index) {
        EXPECT_TRUE(Writer->WriteBlock(options, /*workloadDescriptor*/ {}, GeneratedBlocks[index]));
        WaitFor(flushes[index].Requested.ToFuture().WithTimeout(timeout))
            .ThrowOnError();
    };
    int replyCount = 0;
    auto replyToFlush = [&] (int index, i64 total) {
        flushes[index].Reply.Set(total);
        ++replyCount;
        WaitForPredicate([&] {
            return statistics->DataIOWriteRequests.load() == replyCount;
        }, "Writer did not process the flush response");
    };

    WaitFor(Writer->Open().WithTimeout(timeout))
        .ThrowOnError();

    // Hold the first flush until the client has accounted the second and sent another PutBlocks.
    writeBlock(0);
    writeBlock(1);
    replyToFlush(/*index*/ 1, /*total*/ 100);
    writeBlock(2);
    replyToFlush(/*index*/ 0, GetParam().FirstFlushTotal);
    writeBlock(3);
    replyToFlush(/*index*/ 2, /*total*/ 150);
    writeBlock(4);
    replyToFlush(/*index*/ 3, /*total*/ 200);
    replyToFlush(/*index*/ 4, /*total*/ 250);

    auto meta = New<TDeferredChunkMeta>();
    meta->set_type(0);
    meta->set_format(0);
    *meta->mutable_extensions() = {};
    WaitFor(Writer->Close(options, /*workloadDescriptor*/ {}, meta).WithTimeout(timeout))
        .ThrowOnError();
    EXPECT_EQ(meter->GetIoConsumedInWindow(), 250 + MetaBytes);
    EXPECT_EQ(statistics->DataBytesWrittenToDisk.load(), 250);
    EXPECT_EQ(statistics->MetaBytesWrittenToDisk.load(), MetaBytes);
}

INSTANTIATE_TEST_SUITE_P(
    TJobIoMeterFlushOrderTest,
    TJobIoMeterFlushOrderTest,
    ::testing::Values(
        TWriterTestCase{
            .ReplicationFactor = 1,
            .NodeCount = 1,
            .BlockCount = 5,
            .GroupSize = 1,
            .FirstFlushTotal = 100,
        },
        TWriterTestCase{
            .ReplicationFactor = 1,
            .NodeCount = 1,
            .BlockCount = 5,
            .GroupSize = 1,
            .FirstFlushTotal = 50,
        }));

////////////////////////////////////////////////////////////////////////////////

class TTransportTimeoutWriterTest
    : public TReplicationWriterTest
{
protected:
    TError WriteChunk()
    {
        IChunkWriter::TWriteBlocksOptions writeOptions;
        TWorkloadDescriptor workloadDescriptor;
        auto timeout = TDuration::Seconds(120);

        if (auto error = WaitFor(Writer->Open().WithTimeout(timeout)); !error.IsOK()) {
            return error;
        }

        EXPECT_TRUE(Writer->WriteBlocks(writeOptions, workloadDescriptor, GeneratedBlocks));
        if (auto error = WaitFor(Writer->GetReadyEvent().WithTimeout(timeout)); !error.IsOK()) {
            return error;
        }

        auto deferredMeta = New<TDeferredChunkMeta>();
        deferredMeta->set_type(0);
        deferredMeta->set_format(0);
        deferredMeta->mutable_extensions();
        return WaitFor(Writer->Close(writeOptions, workloadDescriptor, deferredMeta).WithTimeout(timeout));
    }
};

class TPutBlocksTransportTimeoutWriterTest
    : public TTransportTimeoutWriterTest
{ };

TEST_P(TPutBlocksTransportTimeoutWriterTest, RetriesOnlyIfEnabled)
{
    auto error = WriteChunk();
    if (GetParam().RetryOnTransportTimeout) {
        EXPECT_TRUE(error.IsOK()) << ToString(error);
    } else {
        EXPECT_TRUE(error.FindMatching(ELinuxErrorCode::TIMEDOUT)) << ToString(error);
    }
}

INSTANTIATE_TEST_SUITE_P(
    TPutBlocksTransportTimeoutWriterTest,
    TPutBlocksTransportTimeoutWriterTest,
    ::testing::Values(
        TWriterTestCase{
            .ReplicationFactor = 1,
            .NodeCount = 1,
            .BlockCount = 4,
            .RetryOnTransportTimeout = true,
            .TransportTimeoutMethod = "PutBlocks",
        },
        TWriterTestCase{
            .ReplicationFactor = 1,
            .NodeCount = 1,
            .BlockCount = 4,
            .TransportTimeoutMethod = "PutBlocks",
        }));

class TFinishChunkTransportTimeoutWriterTest
    : public TTransportTimeoutWriterTest
{ };

TEST_P(TFinishChunkTransportTimeoutWriterTest, IsNotRetried)
{
    auto error = WriteChunk();
    EXPECT_TRUE(error.FindMatching(ELinuxErrorCode::TIMEDOUT)) << ToString(error);
}

INSTANTIATE_TEST_SUITE_P(
    TFinishChunkTransportTimeoutWriterTest,
    TFinishChunkTransportTimeoutWriterTest,
    ::testing::Values(
        TWriterTestCase{
            .ReplicationFactor = 1,
            .NodeCount = 1,
            .BlockCount = 4,
            .RetryOnTransportTimeout = true,
            .TransportTimeoutMethod = "FinishChunk",
        }));

////////////////////////////////////////////////////////////////////////////////

class TIoFairShareWeightWriterTest
    : public TReplicationWriterTest
{ };

TEST_P(TIoFairShareWeightWriterTest, ReportsIoFairShareWeight)
{
    auto testCase = GetParam();

    IChunkWriter::TWriteBlocksOptions writeOptions;
    if (testCase.AttachJobIoMeter) {
        auto jobIoMeter = New<TJobIoMeter>(TDuration::Hours(1), testCase.EnableJobIoStatistics);
        if (testCase.JobIoFairShareWeight) {
            jobIoMeter->SetIoFairShareWeight(*testCase.JobIoFairShareWeight);
        }
        writeOptions.ClientOptions.JobIoMeter = std::move(jobIoMeter);
    }
    TWorkloadDescriptor workloadDescriptor;

    Writer->Open()
        .Apply(BIND([&] {
            EXPECT_TRUE(Writer->WriteBlocks(writeOptions, workloadDescriptor, GeneratedBlocks));
            return Writer->GetReadyEvent();
        }))
        .Apply(BIND([&] {
            auto deferredMeta = New<TDeferredChunkMeta>();
            deferredMeta->set_type(0);
            deferredMeta->set_format(0);
            *deferredMeta->mutable_extensions() = {};
            return Writer->Close(writeOptions, {}, deferredMeta);
        }))
        .BlockingWait(TDuration::Seconds(120));

    std::optional<double> expectedIoFairShareWeight;
    if (!testCase.AttachJobIoMeter || testCase.EnableJobIoStatistics) {
        if (testCase.IoFairShareWeight) {
            expectedIoFairShareWeight = testCase.IoFairShareWeight;
        } else if (testCase.AttachJobIoMeter) {
            expectedIoFairShareWeight = testCase.JobIoFairShareWeight;
        }
    }
    const bool expectedHasIoConsumed = testCase.AttachJobIoMeter && testCase.EnableJobIoStatistics;
    const double expectedWeight = expectedIoFairShareWeight.value_or(-1);
    for (const auto& service : Services) {
        EXPECT_EQ(service->GetFinishHasIoConsumed(), expectedHasIoConsumed);
        if (testCase.UseProbePutBlocks) {
            EXPECT_EQ(service->GetProbeHasIOConsumed(), expectedHasIoConsumed);
        }
        EXPECT_EQ(service->GetLastIoFairShareWeight(), expectedWeight);
        EXPECT_EQ(service->GetLastFinishIoFairShareWeight(), expectedWeight);
        if (testCase.UseProbePutBlocks) {
            EXPECT_EQ(service->GetLastProbeIOFairShareWeight(), expectedWeight);
        }
    }
}

INSTANTIATE_TEST_SUITE_P(
    TIoFairShareWeightWriterTest,
    TIoFairShareWeightWriterTest,
    ::testing::Values(
        TWriterTestCase{
            .ReplicationFactor = 1,
            .NodeCount = 1,
            .BlockCount = 16,
            .IoFairShareWeight = 2.5,
            .JobIoFairShareWeight = 3.5,
            .AttachJobIoMeter = true,
        },
        TWriterTestCase{
            .UseProbePutBlocks = true,
            .ReplicationFactor = 1,
            .NodeCount = 1,
            .BlockCount = 16,
            .IoFairShareWeight = 2.5,
            .JobIoFairShareWeight = 3.5,
            .AttachJobIoMeter = true,
            .EnableJobIoStatistics = false,
        },
        TWriterTestCase{
            .ReplicationFactor = 3,
            .NodeCount = 3,
            .BlockCount = 16,
            .IoFairShareWeight = 2.5,
        },
        TWriterTestCase{
            .UseProbePutBlocks = true,
            .ReplicationFactor = 1,
            .NodeCount = 1,
            .BlockCount = 16,
            .JobIoFairShareWeight = 0.0,
            .AttachJobIoMeter = true,
        },
        TWriterTestCase{
            .ReplicationFactor = 1,
            .NodeCount = 1,
            .BlockCount = 16,
        }));

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NChunkClient
