#include <gtest/gtest.h>
#include <gmock/gmock.h>

#include <yt/yt/server/node/data_node/ally_replica_manager.h>
#include <yt/yt/server/node/data_node/bootstrap.h>
#include <yt/yt/server/node/data_node/config.h>
#include <yt/yt/server/node/data_node/data_node_service.h>
#include <yt/yt/server/node/data_node/data_node_service_detail.h>
#include <yt/yt/server/node/data_node/chunk_store.h>
#include <yt/yt/server/node/data_node/location_manager.h>
#include <yt/yt/server/node/data_node/chunk_meta_manager.h>
#include <yt/yt/server/node/data_node/master_connector.h>
#include <yt/yt/server/node/data_node/medium_aware_block_cache_manager.h>
#include <yt/yt/server/node/data_node/medium_directory_manager.h>
#include <yt/yt/server/node/data_node/medium_updater.h>
#include <yt/yt/server/node/data_node/network_statistics.h>
#include <yt/yt/server/node/data_node/session.h>
#include <yt/yt/server/node/data_node/session_manager.h>

#include <yt/yt/server/node/cluster_node/bootstrap.h>
#include <yt/yt/server/node/cluster_node/config.h>
#include <yt/yt/server/node/cluster_node/dynamic_config_manager.h>
#include <yt/yt/server/node/cluster_node/master_connector.h>

#include <yt/yt/server/lib/io/huge_page_manager.h>
#include <yt/yt/server/lib/io/io_engine.h>
#include <yt/yt/server/lib/io/io_workload_model.h>

#include <yt/yt/ytlib/misc/memory_usage_tracker.h>

#include <yt/yt/ytlib/test_framework/test_connection.h>

#include <yt/yt/ytlib/chunk_client/chunk_meta_extensions.h>
#include <yt/yt/ytlib/chunk_client/data_node_service_proxy.h>
#include <yt/yt/ytlib/chunk_client/deferred_chunk_meta.h>
#include <yt/yt/ytlib/chunk_client/helpers.h>

#include <yt/yt/ytlib/node_tracker_client/node_tracker_service_proxy.h>

#include <yt/yt/ytlib/api/native/config.h>

#include <yt/yt/client/rpc/helpers.h>

#include <yt/yt/client/table_client/unversioned_row.h>

#include <yt/yt/core/concurrency/action_queue.h>
#include <yt/yt/core/concurrency/config.h>

#include <yt/yt/core/rpc/service_detail.h>

#include <yt/yt/core/ytree/convert.h>
#include <yt/yt/core/ytree/yson_struct.h>

#include <yt/yt/core/test_framework/framework.h>
#include <yt/yt/core/test_framework/test_memory_tracker.h>
#include <yt/yt/core/test_framework/test_proxy_service.h>

#include <yt/yt/core/misc/fair_share_hierarchical_queue.h>
#include <yt/yt/core/misc/fs.h>
#include <yt/yt/core/misc/random.h>

#include <yt/yt/library/disk_manager/disk_info_provider.h>

#include <yt/yt/library/fusion/service_directory.h>

#include <library/cpp/iterator/zip.h>

#include <algorithm>
#include <random>

namespace NYT::NDataNode {

using namespace NApi;
using namespace NCellMasterClient;
using namespace NClusterNode;
using namespace NChunkClient;
using namespace NChunkClient::NProto;
using namespace NNative;
using namespace NObjectClient;
using namespace NRpc;
using namespace NConcurrency;

using NTableClient::MakeUnversionedInt64Value;
using NTableClient::TLegacyOwningKey;
using NTableClient::TOwningKeyBound;
using NTableClient::TUnversionedOwningRowBuilder;

using NYT::NBus::EMultiplexingBand;
using NNative::TConnectionDynamicConfig;

////////////////////////////////////////////////////////////////////////////////

static const NLogging::TLogger Logger("DataNodeServiceTest");

constexpr int TestSsdMediumIndex = 42;
constexpr auto TestSsdMediumName = "ssd_blobs";

////////////////////////////////////////////////////////////////////////////////

TEST(TNetworkStatisticsTest, ReconfigureUpdatesThrottlingWindow)
{
    auto config = New<TDataNodeConfig>();
    config->NetOutThrottlingDuration = TDuration::Hours(1);
    TNetworkStatistics networkStatistics(config);

    networkStatistics.IncrementReadThrottlingCounter("default");
    // Trigger promotion of the newly inserted TSyncMap entry into the read-only snapshot.
    networkStatistics.IncrementReadThrottlingCounter("default");

    NNodeTrackerClient::NProto::TClusterNodeStatistics statistics;
    networkStatistics.UpdateStatistics(&statistics);
    ASSERT_EQ(statistics.network_size(), 1);
    EXPECT_TRUE(statistics.network(0).throttling_reads());

    auto dynamicConfig = New<TDataNodeDynamicConfig>();
    dynamicConfig->NetOutThrottlingDuration = TDuration::Zero();
    networkStatistics.Reconfigure(dynamicConfig);
    statistics.clear_network();
    networkStatistics.UpdateStatistics(&statistics);
    ASSERT_EQ(statistics.network_size(), 1);
    EXPECT_FALSE(statistics.network(0).throttling_reads());
}

////////////////////////////////////////////////////////////////////////////////

TLegacyOwningKey MakeKey(std::initializer_list<i64> values)
{
    TUnversionedOwningRowBuilder builder;
    for (auto value : values) {
        builder.AddValue(MakeUnversionedInt64Value(value));
    }
    return builder.FinishRow();
}

void SetTableSampleRequestBound(
    NChunkClient::NProto::TReqGetTableSamples::TSampleRequest* request,
    const TOwningKeyBound& bound,
    bool useNewFormat)
{
    if (useNewFormat) {
        auto* protoLimit = bound.IsUpper
            ? request->mutable_upper_limit()
            : request->mutable_lower_limit();
        ToProto(protoLimit, NChunkClient::TReadLimit(bound));
        protoLimit->clear_legacy_key();
    } else {
        auto legacyKey = KeyBoundToLegacyRow(bound);
        if (bound.IsUpper) {
            ToProto(request->mutable_upper_key(), legacyKey);
        } else {
            ToProto(request->mutable_lower_key(), legacyKey);
        }
    }
}

////////////////////////////////////////////////////////////////////////////////

TEST(TTableSampleKeyRangeTest, NewFormatIsAuthoritative)
{
    NChunkClient::NProto::TReqGetTableSamples::TSampleRequest request;
    SetTableSampleRequestBound(
        &request,
        TOwningKeyBound::FromRow() >= MakeKey({20}),
        /*useNewFormat*/ true);
    request.set_lower_key("not-a-row");

    auto range = NDetail::GetTableSampleKeyRange(request, /*keyLength*/ 1);
    EXPECT_FALSE(NDetail::IsTableSampleKeyInRange(MakeKey({19}), range));
    EXPECT_TRUE(NDetail::IsTableSampleKeyInRange(MakeKey({20}), range));

    ToProto(request.mutable_lower_limit()->mutable_key_bound_prefix(), MakeKey({10, 20}));
    ToProto(request.mutable_lower_key(), MakeKey({10}));
    EXPECT_THROW(
        NDetail::GetTableSampleKeyRange(request, /*keyLength*/ 1),
        std::exception);
}

TEST(TTableSampleKeyRangeTest, AllowsUnboundedRanges)
{
    for (bool useEmptyLimits : {false, true}) {
        NChunkClient::NProto::TReqGetTableSamples::TSampleRequest request;
        if (useEmptyLimits) {
            request.mutable_lower_limit();
            request.mutable_upper_limit();
        }

        auto range = NDetail::GetTableSampleKeyRange(request, /*keyLength*/ 1);

        EXPECT_TRUE(NDetail::IsTableSampleKeyInRange(MakeKey({10}), range));
    }
}

TEST(TTableSampleKeyRangeTest, FiltersNewAndLegacyFormats)
{
    for (bool useNewFormat : {false, true}) {
        NChunkClient::NProto::TReqGetTableSamples::TSampleRequest request;
        SetTableSampleRequestBound(
            &request,
            TOwningKeyBound::FromRow() > MakeKey({10}),
            useNewFormat);
        SetTableSampleRequestBound(
            &request,
            TOwningKeyBound::FromRow() <= MakeKey({20}),
            useNewFormat);

        auto range = NDetail::GetTableSampleKeyRange(request, /*keyLength*/ 2);
        EXPECT_FALSE(NDetail::IsTableSampleKeyInRange(MakeKey({10, 1}), range));
        EXPECT_TRUE(NDetail::IsTableSampleKeyInRange(MakeKey({11}), range));
        EXPECT_TRUE(NDetail::IsTableSampleKeyInRange(MakeKey({20}), range));
        EXPECT_FALSE(NDetail::IsTableSampleKeyInRange(MakeKey({21}), range));

        NChunkClient::NProto::TReqGetTableSamples::TSampleRequest exactRequest;
        SetTableSampleRequestBound(
            &exactRequest,
            TOwningKeyBound::FromRow() >= MakeKey({10}),
            useNewFormat);
        SetTableSampleRequestBound(
            &exactRequest,
            TOwningKeyBound::FromRow() < MakeKey({20}),
            useNewFormat);

        auto exactRange = NDetail::GetTableSampleKeyRange(exactRequest, /*keyLength*/ 2);
        EXPECT_TRUE(NDetail::IsTableSampleKeyInRange(MakeKey({10}), exactRange));
        EXPECT_FALSE(NDetail::IsTableSampleKeyInRange(MakeKey({20}), exactRange));
    }
}

TEST(TTableSampleKeyRangeTest, ComparesLegacyBoundsWithoutWidening)
{
    auto key = MakeKey({10});
    auto widenedKey = WidenKey(key, /*keyColumnCount*/ 2);

    NChunkClient::NProto::TReqGetTableSamples::TSampleRequest lowerRequest;
    ToProto(lowerRequest.mutable_lower_key(), widenedKey);
    SetTableSampleRequestBound(
        &lowerRequest,
        TOwningKeyBound::FromRow() <= MakeKey({20}),
        /*useNewFormat*/ true);
    auto lowerRange = NDetail::GetTableSampleKeyRange(lowerRequest, /*keyLength*/ 2);
    EXPECT_FALSE(NDetail::IsTableSampleKeyInRange(key, lowerRange));
    EXPECT_TRUE(NDetail::IsTableSampleKeyInRange(widenedKey, lowerRange));

    NChunkClient::NProto::TReqGetTableSamples::TSampleRequest upperRequest;
    SetTableSampleRequestBound(
        &upperRequest,
        TOwningKeyBound::FromRow() >= MakeKey({0}),
        /*useNewFormat*/ true);
    ToProto(upperRequest.mutable_upper_key(), widenedKey);
    auto upperRange = NDetail::GetTableSampleKeyRange(upperRequest, /*keyLength*/ 2);
    EXPECT_TRUE(NDetail::IsTableSampleKeyInRange(key, upperRange));
    EXPECT_FALSE(NDetail::IsTableSampleKeyInRange(widenedKey, upperRange));
}

TEST(TTableSampleKeyRangeTest, WidensShortKeys)
{
    NChunkClient::NProto::TReqGetTableSamples::TSampleRequest request;
    auto boundKey = MakeKey({10});
    auto widenedBoundKey = WidenKey(boundKey, /*keyColumnCount*/ 2);
    SetTableSampleRequestBound(
        &request,
        TOwningKeyBound::FromRow() >= widenedBoundKey,
        /*useNewFormat*/ true);
    SetTableSampleRequestBound(
        &request,
        TOwningKeyBound::FromRow() <= widenedBoundKey,
        /*useNewFormat*/ true);

    auto range = NDetail::GetTableSampleKeyRange(request, /*keyLength*/ 2);
    EXPECT_TRUE(NDetail::IsTableSampleKeyInRange(boundKey, range));
}

TEST(TTableSampleKeyRangeTest, RejectsNonKeySelectors)
{
    using TSetter = std::function<void(NChunkClient::NProto::TReadLimit*)>;
    const std::vector<TSetter> setters = {
        [] (auto* limit) { limit->set_row_index(1); },
        [] (auto* limit) { limit->set_offset(1); },
        [] (auto* limit) { limit->set_chunk_index(1); },
        [] (auto* limit) { limit->set_tablet_index(1); },
        [] (auto* limit) { limit->set_key_index(1); },
    };

    for (const auto& setter : setters) {
        NChunkClient::NProto::TReqGetTableSamples::TSampleRequest request;
        setter(request.mutable_lower_limit());
        EXPECT_THROW(
            NDetail::GetTableSampleKeyRange(request, /*keyLength*/ 1),
            std::exception);
    }
}

////////////////////////////////////////////////////////////////////////////////

std::vector<int> GenerateRandomBlockIdsWithOrder(int min, int max, int count, TRandomGenerator& generator)
{
    std::vector<int> blockIds;
    blockIds.reserve(count);
    for (int i = 0; i < count; ++i) {
        blockIds.push_back(generator.Generate<unsigned>() % (max - min + 1) + min);
    }
    std::sort(blockIds.begin(), blockIds.end());
    blockIds.erase(std::unique(blockIds.begin(), blockIds.end()), blockIds.end());
    return blockIds;
}

std::vector<TChecksum> BlocksToChecksums(const std::vector<TBlock>& blocks)
{
    std::vector<TChecksum> checksums;
    checksums.reserve(blocks.size());
    for (const auto& block : blocks) {
        YT_VERIFY(block.Size() > 0);
        checksums.push_back(block.GetOrComputeChecksum());
    }
    return checksums;
}

std::string GenerateRandomString(int size, TRandomGenerator& generator)
{
    std::string result;
    result.resize(size);
    for (auto& c : result) {
        c = 'a' + (generator.Generate<unsigned>() % 26);
    }
    return result;
}

std::vector<TBlock> CreateBlocks(int count, int blockSize, TRandomGenerator& generator)
{
    std::vector<TBlock> blocks;
    blocks.reserve(count);

    for (int index = 0; index < count; ++index) {
        blocks.emplace_back(TSharedRef::FromString(GenerateRandomString(blockSize, generator)));
    }

    return blocks;
}

int CalculateCummulativeBlockSize(const std::vector<TBlock>& blocks)
{
    int size = 0;
    for (const auto& block : blocks) {
        size += block.Size();
    }
    return size;
}

std::vector<std::vector<bool>> GeneratePairwiseCases(int paramCount)
{
    std::vector<std::vector<bool>> result;
    std::vector<bool> testCase(paramCount, false);

    for (int i = 0; i < paramCount; ++i) {
        for (int j = i + 1; j < paramCount; ++j) {
            testCase[i] = false;
            testCase[j] = true;
            result.push_back(testCase);
            testCase[i] = true;
            testCase[j] = false;
            result.push_back(testCase);
            testCase[i] = true;
            testCase[j] = true;
            result.push_back(testCase);
            testCase[i] = false;
            testCase[j] = false;
            result.push_back(testCase);
        }
    }

    return result;
}

////////////////////////////////////////////////////////////////////////////////

class TDataNodeBootstrapMock
    : public IBootstrap
    , public TBootstrapBase
{
public:
    IMemoryUsageTrackerPtr RpcMemoryUsageTrackerOverride;

    TDataNodeBootstrapMock(IBootstrap* bootstrap, IMasterConnectorPtr masterConnector)
        : TBootstrapBase(bootstrap)
        , Bootstrap_(std::move(bootstrap))
        , MasterConnector_(std::move(masterConnector))
    { }

    void Initialize() override
    {
        Bootstrap_->Initialize();
    }

    void Run() override
    {
        Bootstrap_->Run();
    }

    const TChunkStorePtr& GetChunkStore() const override
    {
        return Bootstrap_->GetChunkStore();
    }

    const IAllyReplicaManagerPtr& GetAllyReplicaManager() const override
    {
        return Bootstrap_->GetAllyReplicaManager();
    }

    const TLocationManagerPtr& GetLocationManager() const override
    {
        return Bootstrap_->GetLocationManager();
    }

    const NDataNode::IChunkMetaManagerPtr& GetChunkMetaManager() const override
    {
        return Bootstrap_->GetChunkMetaManager();
    }

    const TSessionManagerPtr& GetSessionManager() const override
    {
        return Bootstrap_->GetSessionManager();
    }

    const IJobControllerPtr& GetJobController() const override
    {
        return Bootstrap_->GetJobController();
    }

    const IMasterConnectorPtr& GetMasterConnector() const override
    {
        return MasterConnector_;
    }

    const TMediumDirectoryManagerPtr& GetMediumDirectoryManager() const override
    {
        return Bootstrap_->GetMediumDirectoryManager();
    }

    const TMediumUpdaterPtr& GetMediumUpdater() const override
    {
        return Bootstrap_->GetMediumUpdater();
    }

    const IMediumAwareBlockCacheManagerPtr& GetMediumAwareBlockCacheManager() const override
    {
        return Bootstrap_->GetMediumAwareBlockCacheManager();
    }

    NChunkClient::IBlockCachePtr GetBlockCacheForMedium(int mediumIndex) const override
    {
        return Bootstrap_->GetBlockCacheForMedium(mediumIndex);
    }

    const NConcurrency::IThroughputThrottlerPtr& GetThrottler(EDataNodeThrottlerKind kind) const override
    {
        return Bootstrap_->GetThrottler(kind);
    }

    const NConcurrency::IThroughputThrottlerPtr& GetInThrottler(const TWorkloadDescriptor& descriptor) const override
    {
        return Bootstrap_->GetInThrottler(descriptor);
    }

    const NConcurrency::IThroughputThrottlerPtr& GetOutThrottler(const TWorkloadDescriptor& descriptor) const override
    {
        return Bootstrap_->GetOutThrottler(descriptor);
    }

    TNetThrottlingResult CheckNetOutThrottling(
        i64 pendingOutBytes,
        const std::string& networkName,
        const TWorkloadDescriptor& workloadDescriptor,
        bool incrementCounter = true) const override
    {
        return Bootstrap_->CheckNetOutThrottling(
            pendingOutBytes,
            networkName,
            workloadDescriptor,
            incrementCounter);
    }

    TNetThrottlingResult CheckNetInThrottling(
        const std::string& networkName,
        const TWorkloadDescriptor& workloadDescriptor,
        bool incrementCounter = true) const override
    {
        return Bootstrap_->CheckNetInThrottling(
            networkName,
            workloadDescriptor,
            incrementCounter);
    }

    const IJournalDispatcherPtr& GetJournalDispatcher() const override
    {
        return Bootstrap_->GetJournalDispatcher();
    }

    const IInvokerPtr& GetStorageLookupInvoker() const override
    {
        return Bootstrap_->GetStorageLookupInvoker();
    }

    const IInvokerPtr& GetMasterJobInvoker() const override
    {
        return Bootstrap_->GetMasterJobInvoker();
    }

    const TP2PBlockCachePtr& GetP2PBlockCache() const override
    {
        return Bootstrap_->GetP2PBlockCache();
    }

    const TP2PSnooperPtr& GetP2PSnooper() const override
    {
        return Bootstrap_->GetP2PSnooper();
    }

    const TTableSchemaCachePtr& GetTableSchemaCache() const override
    {
        return Bootstrap_->GetTableSchemaCache();
    }

    const NQueryClient::IRowComparerProviderPtr& GetRowComparerProvider() const override
    {
        return Bootstrap_->GetRowComparerProvider();
    }

    const NDataNode::IBlobReaderCachePtr& GetBlobReaderCache() const override
    {
        return Bootstrap_->GetBlobReaderCache();
    }

    const IIOThroughputMeterPtr& GetIOThroughputMeter() const override
    {
        return Bootstrap_->GetIOThroughputMeter();
    }

    const TLocationHealthCheckerPtr& GetLocationHealthChecker() const override
    {
        return Bootstrap_->GetLocationHealthChecker();
    }

    const NRpc::IOverloadControllerPtr& GetOverloadController() const override
    {
        return Bootstrap_->GetOverloadController();
    }

    const IMemoryUsageTrackerPtr& GetRpcMemoryUsageTracker() const override
    {
        return RpcMemoryUsageTrackerOverride ? RpcMemoryUsageTrackerOverride : Bootstrap_->GetRpcMemoryUsageTracker();
    }

    void SetLocationIndexesInHeartbeatsEnabled(bool value) override
    {
        MasterConnector_->SetLocationIndexesInHeartbeatsEnabled(value);
    }

    void SetPerLocationFullHeartbeatsEnabled(bool value) override
    {
        MasterConnector_->SetPerLocationFullHeartbeatsEnabled(value);
    }

private:
    IBootstrap* const Bootstrap_;
    const IMasterConnectorPtr MasterConnector_;
};

////////////////////////////////////////////////////////////////////////////////

struct TMasterConnectorMock
    : public IMasterConnector
{
    MOCK_METHOD(void, Initialize, (), (override));

    MOCK_METHOD(void, ScheduleHeartbeat, (), (override));

    MOCK_METHOD(void, ScheduleJobHeartbeat, (const std::string& jobTrackerAddress), (override));

    MOCK_METHOD(bool, IsOnline, (), (const, override));

    MOCK_METHOD(void, SetLocationIndexesInHeartbeatsEnabled, (bool value), (override));

    MOCK_METHOD(void, SetPerLocationFullHeartbeatsEnabled, (bool value), (override));
};

////////////////////////////////////////////////////////////////////////////////

struct TCellDirectoryMock
    : public ICellDirectory
{
    DEFINE_SIGNAL_OVERRIDE(TCellReconfigurationSignature, CellDirectoryChanged);

    MOCK_METHOD(void, Update, (const NCellMasterClient::NProto::TCellDirectory& protoDirectory, bool duplicate), (override));
    MOCK_METHOD(void, UpdateDefault, (), (override));

    MOCK_METHOD(TCellId, GetPrimaryMasterCellId, (), (override));
    MOCK_METHOD(TCellTag, GetPrimaryMasterCellTag, (), (override));
    MOCK_METHOD(TCellTagList, GetSecondaryMasterCellTags, (), (override));
    MOCK_METHOD(THashSet<TCellId>, GetSecondaryMasterCellIds, (), (override));

    MOCK_METHOD(IChannelPtr, FindMasterChannel, (EMasterChannelKind, TCellTag), (override));
    MOCK_METHOD(IChannelPtr, GetMasterChannelOrThrow, (EMasterChannelKind, TCellTag), (override));
    MOCK_METHOD(IChannelPtr, GetMasterChannelOrThrow, (EMasterChannelKind, TCellId), (override));

    MOCK_METHOD(TCellTagList, GetMasterCellTagsWithRole, (EMasterCellRole), (override));

    MOCK_METHOD(NYTree::IYPathServicePtr, GetOrchidService, (), (override));

    MOCK_METHOD(TCellId, GetRandomMasterCellWithRoleOrThrow, (EMasterCellRole), (override));

    MOCK_METHOD(bool, IsClientSideCacheEnabled, (), (const, override));
    MOCK_METHOD(bool, IsMasterCacheEnabled, (), (const, override));

    MOCK_METHOD(IChannelPtr, FindNonRetryingMasterChannel, (EMasterChannelKind, TCellTag), (override));
    MOCK_METHOD(IChannelPtr, GetNonRetryingMasterChannelOrThrow, (EMasterChannelKind, TCellTag), (override));

    MOCK_METHOD(TSecondaryMasterConnectionConfigs, GetSecondaryMasterConnectionConfigs, (), (override));

    MOCK_METHOD(
        void,
        ReconfigureMasterCellDirectory,
        (const NCellMasterClient::TSecondaryMasterConnectionConfigs& secondaryMasterConnectionConfigs),
        (override));
};

////////////////////////////////////////////////////////////////////////////////

class TTestNodeTrackerService
    : public TServiceBase
{
public:
    TTestNodeTrackerService(IInvokerPtr invoker)
        : TServiceBase(
            std::move(invoker),
            NNodeTrackerClient::TNodeTrackerServiceProxy::GetDescriptor(),
            NLogging::TLogger("TTestNodeTrackerService"))
    {
        RegisterMethod(RPC_SERVICE_METHOD_DESC(RegisterNode)
            .SetHeavy(true));
        RegisterMethod(RPC_SERVICE_METHOD_DESC(Heartbeat)
            .SetHeavy(true));
    }

private:
    DECLARE_RPC_SERVICE_METHOD(NNodeTrackerClient::NProto, RegisterNode)
    {
        response->set_node_id(NodeCounter_++);
        context->Reply();
    }

    DECLARE_RPC_SERVICE_METHOD(NNodeTrackerClient::NProto, Heartbeat)
    {
        context->Reply();
    }

    std::atomic<int> NodeCounter_;
};

////////////////////////////////////////////////////////////////////////////////

DECLARE_REFCOUNTED_STRUCT(TIOEngineConfig)

struct TIOEngineConfig
    : public NYTree::TYsonStruct
{
    int FairShareThreadCount;

    int ReadThreadCount;
    int WriteThreadCount;
    NIO::EDirectIOPolicy UseDirectIOForReads;
    NIO::EDirectIOPolicy UseDirectIOForWrites;
    i64 MinRequestSizeToUseHugePages;

    // Request size in bytes.
    i64 DesiredRequestSize;
    i64 MinRequestSize;
    bool EnableSlicing;

    REGISTER_YSON_STRUCT(TIOEngineConfig);

    static void Register(TRegistrar registrar)
    {
        registrar.Parameter("fair_share_thread_count", &TThis::FairShareThreadCount)
            .GreaterThanOrEqual(1)
            .Default(1);

        registrar.Parameter("read_thread_count", &TThis::ReadThreadCount)
            .GreaterThanOrEqual(1)
            .Default(1);
        registrar.Parameter("write_thread_count", &TThis::WriteThreadCount)
            .GreaterThanOrEqual(1)
            .Default(1);
        registrar.Parameter("min_request_size_to_use_huge_pages", &TThis::MinRequestSizeToUseHugePages)
            .GreaterThanOrEqual(0)
            .Default(2_MB);

        registrar.Parameter("use_direct_io_for_reads", &TThis::UseDirectIOForReads)
            .Default(NIO::EDirectIOPolicy::Never);
        registrar.Parameter("use_direct_io_for_writes", &TThis::UseDirectIOForWrites)
            .Default(NIO::EDirectIOPolicy::Never);

        registrar.Parameter("desired_request_size", &TThis::DesiredRequestSize)
            .GreaterThanOrEqual(4_KB)
            .Default(8_MB);
        registrar.Parameter("min_request_size", &TThis::MinRequestSize)
            .GreaterThanOrEqual(512)
            .Default(4_MB);
        registrar.Parameter("enable_slicing", &TThis::EnableSlicing)
            .Default(true);
    }
};

DEFINE_REFCOUNTED_TYPE(TIOEngineConfig)

////////////////////////////////////////////////////////////////////////////////

class TDataNodeTest
    : public ::testing::Test
{
public:
    struct TDataNodeTestParams
    {
        NIO::EIOEngineType IOEngineType = NIO::EIOEngineType::FairShareHierarchical;
        NIO::EHugeManagerType HugePageManagerType = NIO::EHugeManagerType::Transparent;
        bool EnableHugePageManager = false;
        NIO::EDirectIOPolicy UseDirectIOForReads = NIO::EDirectIOPolicy::Never;
        NIO::EDirectIOPolicy UseDirectIOForWrites = NIO::EDirectIOPolicy::Never;
        i64 MinRequestSizeToUseHugePages = 2_MB;
        bool EnableSequentialIORequests = true;
        std::optional<EReadIORequestsMode> ReadIORequestsMode;
        int MaxInFlightReadRequestCount = std::numeric_limits<int>::max();
        i64 MaxInFlightReadDataSize = 16_MB;
        i64 CoalescedReadMaxGapSize = 10_MB;
        i64 BlockCacheCapacity = 0;
        i64 PerLocationBlockCacheCapacity = 0;
        bool RejectOversizedBlockCacheItems = false;
        int ClusterConnectionThreadPoolSize = 4;
        int ReadThreadCount = 1;
        int WriteThreadCount = 1;
        i64 WriteMemoryLimit = 128_GB;
        i64 ReadMemoryLimit = 128_GB;
        bool ChooseLocationBasedOnIOWeight = false;
        std::vector<double> IOWeights = {1.};
        std::vector<int> SessionCountLimits = {1024};
        bool UseProbePutBlocks = false;
        bool EnableProbePutBlocksFairShare = false;
        bool SkipWriteThrottlingLocations = false;
        bool AlwaysThrottleLocation = false;
        bool EnableWriteThrottlingWritableCheck = false;
        bool EnableInThrottlerQueueWritableCheck = false;
        bool PreallocateDiskSpace = false;
        bool WaitPrecedingBlocksReceived = true;
        TEnumIndexedArray<EWorkloadCategory, std::optional<double>> FairShareWorkloadCategoryWeights;
        double WeightedRequestWeight = 1.0;
        double UnweightedRequestWeight = 1.0;
        TDuration DelayBeforePerformPutBlocks = TDuration::Seconds(2);
        bool EnableMediumAwareBlockCache = false;
        THashMap<std::string, NConcurrency::TFairThrottlerBucketConfigPtr> InThrottlers;
        THashMap<std::string, NConcurrency::TFairThrottlerBucketConfigPtr> OutThrottlers;
    };

    TDataNodeTest() = default;

    explicit TDataNodeTest(const TDataNodeTestParams& testParams)
        : TestParams_(testParams)
    { }

    TStoreLocationConfigPtr GenerateStoreLocationConfig(double ioWeight, int sessionCountLimit)
    {
        auto storeLocationConfig = New<TStoreLocationConfig>();
        storeLocationConfig->Path = Format("%v/%v/chunk_store", RootLocationsPath_, GenerateRandomString(5, Generator_));
        storeLocationConfig->IOEngineType = TestParams_.IOEngineType;
        auto ioEngineConfig = New<TIOEngineConfig>();
        ioEngineConfig->ReadThreadCount = TestParams_.ReadThreadCount;
        ioEngineConfig->WriteThreadCount = TestParams_.WriteThreadCount;
        ioEngineConfig->UseDirectIOForReads = TestParams_.UseDirectIOForReads;
        ioEngineConfig->UseDirectIOForWrites = TestParams_.UseDirectIOForWrites;
        ioEngineConfig->MinRequestSizeToUseHugePages = TestParams_.MinRequestSizeToUseHugePages;
        storeLocationConfig->IOConfig = NYTree::ConvertToNode(ioEngineConfig);
        storeLocationConfig->IOWeight = ioWeight;
        storeLocationConfig->SessionCountLimit = sessionCountLimit;
        storeLocationConfig->Throttlers = {};
        storeLocationConfig->WriteMemoryLimit = TestParams_.WriteMemoryLimit;
        storeLocationConfig->ReadMemoryLimit = TestParams_.ReadMemoryLimit;
        storeLocationConfig->CoalescedReadMaxGapSize = TestParams_.CoalescedReadMaxGapSize;
        storeLocationConfig->FairShareWorkloadCategoryWeights = TestParams_.FairShareWorkloadCategoryWeights;
        storeLocationConfig->WeightedRequestWeight = TestParams_.WeightedRequestWeight;
        storeLocationConfig->UnweightedRequestWeight = TestParams_.UnweightedRequestWeight;

        for (auto kind : TEnumTraits<EChunkLocationThrottlerKind>::GetDomainValues()) {
            if (!storeLocationConfig->Throttlers[kind]) {
                storeLocationConfig->Throttlers[kind] = New<NConcurrency::TRelativeThroughputThrottlerConfig>();
            }
        }
        return storeLocationConfig;
    }

    TClusterNodeBootstrapConfigPtr GenerateClusterBootstrapConfig()
    {
        auto bootstrapConfig = New<TClusterNodeBootstrapConfig>();
        bootstrapConfig->Flavors = {NNodeTrackerClient::ENodeFlavor::Data};
        bootstrapConfig->ClusterConnection = New<TConnectionCompoundConfig>();
        bootstrapConfig->ClusterConnection->Static = New<TConnectionStaticConfig>();
        bootstrapConfig->ClusterConnection->Static->PrimaryMaster = New<TMasterConnectionConfig>();
        bootstrapConfig->ClusterConnection->Static->PrimaryMaster->Addresses = {PrimaryMasterAddress};
        bootstrapConfig->ClusterConnection->Static->PrimaryMaster->CellId = CellId;

        bootstrapConfig->HugePageManager = New<NIO::THugePageManagerConfig>();
        bootstrapConfig->HugePageManager->Type = TestParams_.HugePageManagerType;
        bootstrapConfig->HugePageManager->Enabled = TestParams_.EnableHugePageManager;
        bootstrapConfig->HugePageManager->PagesPerBlob = 2;

        bootstrapConfig->ClusterConnection->Dynamic = New<TConnectionDynamicConfig>();
        bootstrapConfig->ClusterConnection->Dynamic->ThreadPoolSize = TestParams_.ClusterConnectionThreadPoolSize;

        bootstrapConfig->DataNode = New<TDataNodeConfig>();
        bootstrapConfig->DataNode->EnableSequentialIORequests = TestParams_.EnableSequentialIORequests;
        bootstrapConfig->DataNode->ReadIORequestsMode = TestParams_.ReadIORequestsMode;
        bootstrapConfig->DataNode->MaxInFlightReadRequestCount = TestParams_.MaxInFlightReadRequestCount;
        bootstrapConfig->DataNode->MaxInFlightReadDataSize = TestParams_.MaxInFlightReadDataSize;

        bootstrapConfig->DataNode->MasterConnector = New<TMasterConnectorConfig>();
        bootstrapConfig->DataNode->MasterConnector->JobHeartbeatPeriod = TDuration::Seconds(1);

        bootstrapConfig->DataNode->BlockCache = New<TBlockCacheConfig>();
        auto cacheConfig = New<TSlruCacheConfig>();
        cacheConfig->Capacity = TestParams_.BlockCacheCapacity;
        cacheConfig->RejectOversizedItems = TestParams_.RejectOversizedBlockCacheItems;
        bootstrapConfig->DataNode->BlockCache->CompressedData = cacheConfig;
        bootstrapConfig->DataNode->BlockCache->UncompressedData = cacheConfig;

        if (TestParams_.EnableMediumAwareBlockCache) {
            auto createMediumBlockCacheConfig = [&] {
                auto config = New<TBlockCacheConfig>();
                config->CompressedData->Capacity = TestParams_.PerLocationBlockCacheCapacity;
                return config;
            };

            auto managerConfig = bootstrapConfig->DataNode->MediumAwareBlockCacheManager;
            managerConfig->Enable = true;
            managerConfig->BlockCacheConfigPerMediumPerLocation[DefaultStoreMediumName] =
                createMediumBlockCacheConfig();
            managerConfig->BlockCacheConfigPerMediumPerLocation[TestSsdMediumName] =
                createMediumBlockCacheConfig();
        }

        bootstrapConfig->DataNode->ChooseLocationBasedOnIOWeight = TestParams_.ChooseLocationBasedOnIOWeight;
        bootstrapConfig->DataNode->SkipWriteThrottlingLocations = TestParams_.SkipWriteThrottlingLocations;

        for (auto kind : TEnumTraits<EDataNodeThrottlerKind>::GetDomainValues()) {
            if (!bootstrapConfig->DataNode->Throttlers[kind]) {
                bootstrapConfig->DataNode->Throttlers[kind] = New<NConcurrency::TRelativeThroughputThrottlerConfig>();
            }
        }

        bootstrapConfig->InThrottlers = TestParams_.InThrottlers;
        bootstrapConfig->OutThrottlers = TestParams_.OutThrottlers;

        for (const auto& [ioWeight, sessionCountLimit] : Zip(TestParams_.IOWeights, TestParams_.SessionCountLimits)) {
            bootstrapConfig->DataNode->StoreLocations.push_back(GenerateStoreLocationConfig(ioWeight, sessionCountLimit));
        }

        bootstrapConfig->ResourceLimits->TotalMemory = 256_GB;
        for (auto kind : TEnumTraits<EMemoryCategory>::GetDomainValues()) {
            bootstrapConfig->ResourceLimits->MemoryLimits[kind] = New<TMemoryLimit>();
            bootstrapConfig->ResourceLimits->MemoryLimits[kind]->Value = 128_GB;
        }

        return bootstrapConfig;
    }

    void SetUp() override
    {
        ActionQueue_ = New<NConcurrency::TActionQueue>();
        auto nodeTrackerService = New<TTestNodeTrackerService>(ActionQueue_->GetInvoker());

        auto cellDirectoryMock = New<TCellDirectoryMock>();

        auto nodeDirectory = New<NNodeTrackerClient::TNodeDirectory>();
        nodeDirectory->AddDescriptor(
            NYT::NNodeTrackerClient::TNodeId(0),
            NNodeTrackerClient::TNodeDescriptor(std::string(PrimaryMasterAddress)));

        auto masterChannelFactory = CreateTestChannelFactory(
            THashMap<std::string, IServicePtr>{{PrimaryMasterAddress, nodeTrackerService}},
            THashMap<std::string, IServicePtr>());

        MemoryTracker_ = CreateNodeMemoryTracker(32_MB, New<TNodeMemoryTrackerConfig>(), {});

        TestConnection_ = CreateConnection(
            std::move(masterChannelFactory),
            /*networkPreferenceList*/ {"default"},
            std::move(nodeDirectory),
            /*nodeStatusDirectory*/ nullptr,
            ActionQueue_->GetInvoker(),
            MemoryTracker_);

        EXPECT_CALL(*TestConnection_, CreateNativeClient).WillRepeatedly([this] (const NApi::NNative::TClientOptions& options) -> NApi::NNative::IClientPtr
            {
                return New<TClient>(TestConnection_, options, MemoryTracker_);
            });
        EXPECT_CALL(*TestConnection_, GetClusterDirectory).WillRepeatedly(testing::DoDefault());
        EXPECT_CALL(*TestConnection_, SubscribeReconfigured).WillRepeatedly(testing::DoDefault());
        EXPECT_CALL(*TestConnection_, GetPrimaryMasterCellTag).WillRepeatedly([] () -> TCellTag {
            return TCellTag(0xf003);
        });
        EXPECT_CALL(*TestConnection_, GetMasterCellId).WillRepeatedly([] () -> TCellId {
            return CellId;
        });
        EXPECT_CALL(*cellDirectoryMock, GetPrimaryMasterCellId).WillRepeatedly([] () -> TCellId {
            return CellId;
        });
        EXPECT_CALL(*TestConnection_, GetPrimaryMasterCellId).WillRepeatedly([] () -> TCellId {
            return CellId;
        });
        CellDirectoryMock_ = cellDirectoryMock;
        EXPECT_CALL(*TestConnection_, GetMasterCellDirectory).WillRepeatedly([this] () -> const NCellMasterClient::ICellDirectoryPtr& {
            return CellDirectoryMock_;
        });
        EXPECT_CALL(*TestConnection_, GetSecondaryMasterCellTags).WillRepeatedly([] () -> TCellTagList {
            return {};
        });

        ClusterNodeBootstrap_ = NClusterNode::CreateNodeBootstrap(
            GenerateClusterBootstrapConfig(),
            NYTree::GetEphemeralNodeFactory(false)->CreateMap(),
            NFusion::CreateServiceDirectory(),
            TestConnection_);
        ClusterNodeBootstrap_->Initialize();

        MasterConnectorMock_ = New<TMasterConnectorMock>();
        EXPECT_CALL(*MasterConnectorMock_, IsOnline).WillRepeatedly(testing::Return(true));
        DataNodeBootstrapMock_ = New<TDataNodeBootstrapMock>(
            ClusterNodeBootstrap_->GetDataNodeBootstrap(),
            MasterConnectorMock_);
        DataNodeBootstrap_ = DataNodeBootstrapMock_;

        // if (CellDirectoryMock_) {
        //     testing::Mock::AllowLeak(CellDirectoryMock_.Get());
        // }

        if (MasterConnectorMock_) {
            testing::Mock::AllowLeak(MasterConnectorMock_.Get());
        }

        if (TestConnection_) {
            testing::Mock::AllowLeak(TestConnection_.Get());
        }

        DataNodeService_ = CreateDataNodeService(DataNodeBootstrap_->GetConfig()->DataNode, DataNodeBootstrap_.Get());
        DataNodeBootstrap_->GetDynamicConfigManager()->GetConfig()->DataNode->UseProbePutBlocks = TestParams_.UseProbePutBlocks;
        DataNodeBootstrap_->GetDynamicConfigManager()->GetConfig()->DataNode->EnableProbePutBlocksFairShare = TestParams_.EnableProbePutBlocksFairShare;
        DataNodeBootstrap_->GetDynamicConfigManager()->GetConfig()->DataNode->TestingOptions->AlwaysThrottleLocation = TestParams_.AlwaysThrottleLocation;
        DataNodeBootstrap_->GetDynamicConfigManager()->GetConfig()->DataNode->EnableWriteThrottlingWritableCheck = TestParams_.EnableWriteThrottlingWritableCheck;
        DataNodeBootstrap_->GetDynamicConfigManager()->GetConfig()->DataNode->EnableInThrottlerQueueWritableCheck = TestParams_.EnableInThrottlerQueueWritableCheck;
        DataNodeBootstrap_->GetDynamicConfigManager()->GetConfig()->DataNode->TestingOptions->DelayBeforePerformPutBlocks = TestParams_.DelayBeforePerformPutBlocks;
        DataNodeBootstrap_->GetDynamicConfigManager()->GetConfig()->DataNode->PreallocateDiskSpace = TestParams_.PreallocateDiskSpace;
        DataNodeBootstrap_->GetDynamicConfigManager()->GetConfig()->DataNode->WaitPrecedingBlocksReceived = TestParams_.WaitPrecedingBlocksReceived;
        DataNodeBootstrap_->GetDynamicConfigManager()->GetConfig()->FairShareHierarchicalScheduler->WindowSize = TDuration::Seconds(1);
        DataNodeBootstrap_->GetFairShareHierarchicalScheduler()->Reconfigure(DataNodeBootstrap_->GetDynamicConfigManager()->GetConfig()->FairShareHierarchicalScheduler);
        ChannelFactory_ = CreateTestChannelFactory(
            THashMap<std::string, IServicePtr>{{DataNodeServiceAddress, DataNodeService_}},
            THashMap<std::string, IServicePtr>());
    }

    void TearDown() override
    {
        MemoryTracker_->ClearTrackers();
        MemoryTracker_.Reset();
        ChannelFactory_.Reset();
        DataNodeService_->Stop().BlockingWait();
        DataNodeService_.Reset();
        DataNodeBootstrap_.Reset();
        DataNodeBootstrapMock_.Reset();
        ClusterNodeBootstrap_.Reset();
        ActionQueue_->Shutdown(true);
        ActionQueue_.Reset();
        CellDirectoryMock_.Reset();
        MasterConnectorMock_.Reset();
        TestConnection_.Reset();

        NFS::RemoveRecursive(RootLocationsPath_);
    }

    const NDataNode::IBootstrapPtr& GetDataNodeBootstrap() const {
        return DataNodeBootstrap_;
    }

    void UpdateLocationMedium(const TChunkLocationPtr& location, int mediumIndex)
    {
        auto bootstrap = DataNodeBootstrap_;
        auto locationUuid = location->GetUuid();

        WaitFor(BIND([bootstrap, locationUuid, mediumIndex] {
            NChunkClient::NProto::TMediumDirectory mediumDirectory;
            auto addMedium = [&] (const std::string& name, int index) {
                auto* descriptor = mediumDirectory.add_medium_descriptors();
                descriptor->set_name(name);
                descriptor->set_index(index);
                descriptor->set_priority(0);
                descriptor->mutable_domestic_medium_descriptor();
            };
            addMedium(DefaultStoreMediumName, DefaultStoreMediumIndex);
            addMedium(TestSsdMediumName, TestSsdMediumIndex);

            bootstrap->GetMediumDirectoryManager()->UpdateMediumDirectory(mediumDirectory);

            NDataNodeTrackerClient::NProto::TMediumOverrides mediumOverrides;
            auto* mediumOverride = mediumOverrides.add_overrides();
            ToProto(mediumOverride->mutable_location_uuid(), locationUuid);
            mediumOverride->set_medium_index(mediumIndex);
            bootstrap->GetMediumUpdater()->UpdateLocationMedia(mediumOverrides);
        }).AsyncVia(bootstrap->GetControlInvoker()).Run())
            .ThrowOnError();
    }

    const NConcurrency::TActionQueuePtr& GetActionQueue() const
    {
        return ActionQueue_;
    }

    TSessionId CreateJournalSessionId() const
    {
        return TSessionId(MakeRandomId(EObjectType::JournalChunk, TCellTag(0xf003)), GenericMediumIndex);
    }

    NIO::IIOEngineWorkloadModelPtr GetStoreLocationIOWorkloadModel() const
    {
        const auto& locations = GetDataNodeBootstrap()->GetChunkStore()->Locations();
        YT_VERIFY(!locations.empty());
        return locations.front()->GetIOEngineModel();
    }

    static i64 GetWriteRequestCount(const NIO::TRequestLatencies& requestLatencies, EWorkloadCategory category)
    {
        return NIO::ComputeHistogramSummary(requestLatencies.Writes[category]).TotalCount;
    }

    std::optional<i64> WaitForWriteRequestCount(
        const NIO::IIOEngineWorkloadModelPtr& ioEngineModel,
        EWorkloadCategory category,
        TDuration timeout = TDuration::Seconds(15)) const
    {
        auto deadline = TInstant::Now() + timeout;
        while (TInstant::Now() < deadline) {
            if (auto requestLatencies = ioEngineModel->GetRequestLatencies()) {
                auto writeRequestCount = GetWriteRequestCount(*requestLatencies, category);
                if (writeRequestCount > 0) {
                    return writeRequestCount;
                }
            }

            TDelayedExecutor::WaitForDuration(TDuration::MilliSeconds(100));
        }

        return std::nullopt;
    }

    auto StartChunk(const TSessionId& sessionId, bool useProbePutBlocks, bool preallocateDiskSpace, bool useDirectIo, TWorkloadDescriptor workloadDescriptor = {}, bool disableSendBlocks = false)
    {
        auto channel = ChannelFactory_->CreateChannel(DataNodeServiceAddress);
        TDataNodeServiceProxy proxy(channel);

        auto req = proxy.StartChunk();
        req->set_use_probe_put_blocks(useProbePutBlocks);
        req->set_preallocate_disk_space(preallocateDiskSpace);
        req->set_use_direct_io(useDirectIo);
        req->set_disable_send_blocks(disableSendBlocks);
        ToProto(req->mutable_session_id(), sessionId);
        SetRequestWorkloadDescriptor(req, workloadDescriptor);

        return req->Invoke();
    }

    auto ProbePutBlocks(
        const TSessionId& sessionId,
        i64 cumulativeBlockSize,
        std::optional<i64> ioConsumed = {},
        std::optional<double> ioFairShareWeight = {})
    {
        auto channel = ChannelFactory_->CreateChannel(DataNodeServiceAddress);
        TDataNodeServiceProxy proxy(channel);

        auto req = proxy.ProbePutBlocks();
        req->set_cumulative_block_size(cumulativeBlockSize);
        ToProto(req->mutable_session_id(), sessionId);
        YT_OPTIONAL_SET_PROTO(req, io_consumed, ioConsumed);
        YT_OPTIONAL_SET_PROTO(req, io_fair_share_weight, ioFairShareWeight);
        return req->Invoke();
    }

    auto PingSession(const TSessionId& sessionId)
    {
        auto channel = ChannelFactory_->CreateChannel(DataNodeServiceAddress);
        TDataNodeServiceProxy proxy(channel);

        auto req = proxy.PingSession();
        ToProto(req->mutable_session_id(), sessionId);
        return req->Invoke();
    }

    auto PutBlocks(
        const TSessionId& sessionId,
        const std::vector<TBlock>& blocks,
        int firstBlockIndex,
        i64 cumulativeBlockSize,
        bool populateCache = false,
        std::optional<i64> ioConsumed = {},
        std::optional<double> ioFairShareWeight = {})
    {
        auto channel = ChannelFactory_->CreateChannel(DataNodeServiceAddress);
        TDataNodeServiceProxy proxy(channel);

        auto req = proxy.PutBlocks();
        req->SetResponseHeavy(true);
        req->SetMultiplexingBand(EMultiplexingBand::Heavy);
        ToProto(req->mutable_session_id(), sessionId);
        req->set_first_block_index(firstBlockIndex);
        req->set_cumulative_block_size(cumulativeBlockSize);
        req->set_populate_cache(populateCache);
        YT_OPTIONAL_SET_PROTO(req, io_consumed, ioConsumed);
        YT_OPTIONAL_SET_PROTO(req, io_fair_share_weight, ioFairShareWeight);
        req->SetTimeout(RequestTimeout_);
        SetRpcAttachedBlocks(req, blocks);

        return req->Invoke();
    }

    auto FlushBlocks(const TSessionId& sessionId, int blockIndex)
    {
        auto channel = ChannelFactory_->CreateChannel(DataNodeServiceAddress);
        TDataNodeServiceProxy proxy(channel);

        auto req = proxy.FlushBlocks();
        req->set_block_index(blockIndex);
        req->SetTimeout(RequestTimeout_);
        ToProto(req->mutable_session_id(), sessionId);

        return req->Invoke();
    }

    auto FinishChunk(
        const TSessionId& sessionId,
        int blockCount,
        std::optional<i64> ioConsumed = {},
        std::optional<double> ioFairShareWeight = {})
    {
        auto channel = ChannelFactory_->CreateChannel(DataNodeServiceAddress);
        TDataNodeServiceProxy proxy(channel);

        auto req = proxy.FinishChunk();
        auto deferredMeta = New<TDeferredChunkMeta>();
        deferredMeta->set_type(ToProto(EChunkType::File));
        deferredMeta->set_format(ToProto(EChunkFormat::FileDefault));
        *deferredMeta->mutable_extensions() = {};
        *req->mutable_chunk_meta() = *deferredMeta;
        req->set_block_count(blockCount);
        YT_OPTIONAL_SET_PROTO(req, io_consumed, ioConsumed);
        YT_OPTIONAL_SET_PROTO(req, io_fair_share_weight, ioFairShareWeight);
        req->SetTimeout(RequestTimeout_);
        ToProto(req->mutable_session_id(), sessionId);

        return req->Invoke();
    }

    auto CancelChunk(const TSessionId& sessionId, bool waitForCancelation = false)
    {
        auto channel = ChannelFactory_->CreateChannel(DataNodeServiceAddress);
        TDataNodeServiceProxy proxy(channel);

        auto req = proxy.CancelChunk();
        req->SetTimeout(RequestTimeout_);
        ToProto(req->mutable_session_id(), sessionId);
        req->set_wait_for_cancelation(waitForCancelation);

        return req->Invoke();
    }

    auto GetBlockSet(
        const TChunkId& chunkId,
        const std::vector<int>& blockIndices,
        bool populateCache,
        bool fetchFromCache,
        bool fetchFromDisk,
        TWorkloadDescriptor workloadDescriptor = {},
        std::optional<TDuration> requestTimeout = {},
        std::optional<i64> ioConsumed = {},
        std::optional<double> ioFairShareWeight = {},
        bool fetchNodeDescriptors = false)
    {
        auto channel = ChannelFactory_->CreateChannel(DataNodeServiceAddress);
        TDataNodeServiceProxy proxy(channel);

        auto req = proxy.GetBlockSet();
        req->SetResponseHeavy(true);
        req->SetMultiplexingBand(EMultiplexingBand::Heavy);
        req->SetMultiplexingParallelism(1);
        SetRequestWorkloadDescriptor(req, workloadDescriptor);
        ToProto(req->mutable_chunk_id(), chunkId);
        for (auto blockIndex : blockIndices) {
            req->add_block_indexes(blockIndex);
        }
        auto timeout = requestTimeout.value_or(RequestTimeout_);
        req->Header().set_timeout(ToProto(timeout));
        req->Header().set_start_time(ToProto(TInstant::Now()));
        req->SetTimeout(timeout);
        req->set_populate_cache(populateCache);
        req->set_fetch_from_cache(fetchFromCache);
        req->set_fetch_from_disk(fetchFromDisk);
        req->set_fetch_node_descriptors(fetchNodeDescriptors);
        YT_OPTIONAL_SET_PROTO(req, io_consumed, ioConsumed);
        YT_OPTIONAL_SET_PROTO(req, io_fair_share_weight, ioFairShareWeight);

        TGuid readSessionId{};
        readSessionId.Parts32[0] = Counter_++;
        ToProto(req->mutable_read_session_id(), readSessionId);

        return req->Invoke();
    }

    auto ProbeBlockSet(
        const TChunkId& chunkId,
        const std::vector<int>& blockIndices,
        bool fetchNodeDescriptors = false,
        bool enableP2P = false)
    {
        auto channel = ChannelFactory_->CreateChannel(DataNodeServiceAddress);
        TDataNodeServiceProxy proxy(channel);

        auto req = proxy.ProbeBlockSet();
        SetRequestWorkloadDescriptor(req, TWorkloadDescriptor{});
        ToProto(req->mutable_chunk_id(), chunkId);

        for (auto blockIndex : blockIndices) {
            req->add_block_indexes(blockIndex);
        }

        req->set_enable_p2p(enableP2P);
        req->set_fetch_node_descriptors(fetchNodeDescriptors);
        req->SetTimeout(RequestTimeout_);
        return req->Invoke();
    }

    auto ProbeChunkSet(
        const std::vector<TChunkId>& chunkIds,
        bool fetchNodeDescriptors = false)
    {
        auto channel = ChannelFactory_->CreateChannel(DataNodeServiceAddress);
        TDataNodeServiceProxy proxy(channel);

        auto req = proxy.ProbeChunkSet();
        SetRequestWorkloadDescriptor(req, TWorkloadDescriptor{});

        for (auto chunkId : chunkIds) {
            ToProto(req->add_chunk_ids(), chunkId);
            req->add_ally_replicas_revisions(0);
        }

        req->set_fetch_node_descriptors(fetchNodeDescriptors);
        req->SetTimeout(RequestTimeout_);
        return req->Invoke();
    }

    auto GetChunkFragmentSet(
        const std::vector<TChunkId>& chunkIds,
        bool fetchNodeDescriptors = false)
    {
        auto channel = ChannelFactory_->CreateChannel(DataNodeServiceAddress);
        TDataNodeServiceProxy proxy(channel);

        auto req = proxy.GetChunkFragmentSet();
        SetRequestWorkloadDescriptor(req, TWorkloadDescriptor{});
        ToProto(req->mutable_read_session_id(), TGuid::Create());
        req->set_fetch_node_descriptors(fetchNodeDescriptors);

        for (auto chunkId : chunkIds) {
            auto* subrequest = req->add_subrequests();
            ToProto(subrequest->mutable_chunk_id(), chunkId);
            subrequest->set_ally_replicas_revision(0);
        }

        req->SetTimeout(RequestTimeout_);
        return req->Invoke();
    }

    void ConfigureRpcService(NYson::TYsonStringBuf config)
    {
        DataNodeService_->Configure(New<TServiceCommonConfig>(), NYTree::ConvertToNode(config));
    }

    void SetRpcMemoryUsageTracker(IMemoryUsageTrackerPtr tracker)
    {
        DataNodeBootstrapMock_->RpcMemoryUsageTrackerOverride = std::move(tracker);
    }

    auto GetChunkMeta(
        const TChunkId& chunkId,
        TWorkloadDescriptor workloadDescriptor,
        std::optional<i64> ioConsumed = {},
        std::optional<double> ioFairShareWeight = {})
    {
        auto channel = ChannelFactory_->CreateChannel(DataNodeServiceAddress);
        TDataNodeServiceProxy proxy(channel);

        auto req = proxy.GetChunkMeta();
        ToProto(req->mutable_chunk_id(), chunkId);
        req->set_all_extension_tags(true);
        SetRequestWorkloadDescriptor(req, workloadDescriptor);
        YT_OPTIONAL_SET_PROTO(req, io_consumed, ioConsumed);
        YT_OPTIONAL_SET_PROTO(req, io_fair_share_weight, ioFairShareWeight);
        req->SetTimeout(RequestTimeout_);
        return req->Invoke();
    }

    std::vector<TBlock> FillWithRandomBlocks(
        TSessionId sessionId,
        int blockCount,
        int blockSize,
        bool useProbePutBlocks = false,
        bool preallocateDiskSpace = false,
        bool useDirectIo = false,
        bool populateCache = false)
    {
        auto blocks = CreateBlocks(blockCount, blockSize, Generator_);
        auto cummulativeBlockSize = CalculateCummulativeBlockSize(blocks);
        WaitFor(StartChunk(sessionId, useProbePutBlocks, preallocateDiskSpace, useDirectIo))
            .ThrowOnError();
        if (useProbePutBlocks) {
            int approvedCumulativeBlockSize = 0;
            do {
                auto resp = WaitFor(ProbePutBlocks(sessionId, cummulativeBlockSize));
                approvedCumulativeBlockSize = resp.Value()->probe_put_blocks_state().approved_cumulative_block_size();
            } while (approvedCumulativeBlockSize < cummulativeBlockSize);
        }
        std::vector<TFuture<void>> putBlocks(blocks.size());
        std::vector<int> indices(blocks.size());
        std::iota(std::begin(indices), std::end(indices), 0);
        std::random_shuffle(std::begin(indices), std::end(indices));
        for (auto i : indices) {
            putBlocks[i] = PutBlocks(
                sessionId,
                {blocks[i]},
                i,
                cummulativeBlockSize,
                populateCache)
                .AsVoid();
        }
        WaitFor(AllSucceeded(putBlocks))
            .ThrowOnError();
        WaitFor(FlushBlocks(sessionId, blockCount - 1))
            .ThrowOnError();
        WaitFor(FinishChunk(sessionId, blockCount))
            .ThrowOnError();
        return blocks;
    }

private:
    static constexpr TCellId CellId{0xa0f7b159, 0x17c04060, 0x41a0259, 0x46d5f0b7};
    static constexpr const char* DataNodeServiceAddress = "local:1045";
    static constexpr const char* PrimaryMasterAddress = "local:1081";

    const TDuration RequestTimeout_ = TDuration::Seconds(30);
    const TDataNodeTestParams TestParams_;

    TRandomGenerator Generator_{RandomNumber<ui64>()};

    TString RootLocationsPath_ = Format("/tmp/locations/%v", GenerateRandomString(5, Generator_));

    std::atomic<int> Counter_ = 0;

    INodeMemoryTrackerPtr MemoryTracker_;
    NConcurrency::TActionQueuePtr ActionQueue_;
    NClusterNode::IBootstrapPtr ClusterNodeBootstrap_;
    TIntrusivePtr<TDataNodeBootstrapMock> DataNodeBootstrapMock_;
    NDataNode::IBootstrapPtr DataNodeBootstrap_;
    IServicePtr DataNodeService_;
    IChannelFactoryPtr ChannelFactory_;
    NCellMasterClient::ICellDirectoryPtr CellDirectoryMock_;
    TIntrusivePtr<TMasterConnectorMock> MasterConnectorMock_;
    TIntrusivePtr<TTestConnection> TestConnection_;
};

////////////////////////////////////////////////////////////////////////////////

class TMockDiskInfoProvider
    : public NDiskManager::IDiskInfoProvider
{
public:
    MOCK_METHOD(const THashSet<std::string>&, GetConfigDiskIds, (), (const, override));
    MOCK_METHOD(bool, IsDiskInScope, (const NDiskManager::TDiskInfo&), (const, override));
    MOCK_METHOD(TFuture<std::vector<NDiskManager::TDiskInfo>>, GetYTDiskInfos, (), (override));
    MOCK_METHOD(TFuture<void>, UpdateDiskCache, (), (override));
    MOCK_METHOD(TFuture<void>, RecoverDisk, (const std::string&), (override));
    MOCK_METHOD(TFuture<void>, FailDisk, (const NDiskManager::TDiskInfo&, const std::string&), (override));
    MOCK_METHOD(TFuture<bool>, GetHotSwapEnabled, (), (override));
};

TEST_F(TDataNodeTest, DestroyWaitsForOwnedDiskToReturn)
{
    const auto& bootstrap = GetDataNodeBootstrap();
    const auto& chunkStore = bootstrap->GetChunkStore();
    ASSERT_EQ(chunkStore->Locations().size(), 1u);
    auto location = chunkStore->Locations().front();
    auto provider = New<TMockDiskInfoProvider>();
    testing::Mock::AllowLeak(provider.Get());
    EXPECT_CALL(*provider, RecoverDisk("foreign")).Times(0);
    EXPECT_CALL(*provider, RecoverDisk("owned")).WillOnce(testing::Return(OKFuture));
    EXPECT_CALL(*provider, IsDiskInScope(testing::_))
        .WillRepeatedly([] (const NDiskManager::TDiskInfo& disk) { return disk.DiskId == "owned"; });

    NDiskManager::TDiskInfo ownedDisk{
        .DiskId = "owned",
        .DeviceName = location->GetStaticConfig()->DeviceName,
        .State = NDiskManager::EDiskState::Failed,
        .StorageClass = NDiskManager::EStorageClass::Hdd,
    };
    auto foreignDisk = ownedDisk;
    foreignDisk.DiskId = "foreign";

    EXPECT_CALL(*provider, GetHotSwapEnabled())
        .WillOnce(testing::Return(MakeFuture(true)))
        .WillOnce(testing::Return(MakeFuture(true)))
        .WillOnce(testing::Return(MakeFuture(true)))
        .WillRepeatedly(testing::Return(MakeFuture(false)));
    EXPECT_CALL(*provider, UpdateDiskCache()).WillRepeatedly(testing::Return(OKFuture));
    EXPECT_CALL(*provider, GetYTDiskInfos())
        .WillOnce(testing::Return(MakeFuture(std::vector<NDiskManager::TDiskInfo>{})))
        .WillOnce([location, foreignDisk] {
            EXPECT_EQ(location->GetState(), NNode::ELocationState::Destroying);
            return MakeFuture(std::vector{foreignDisk});
        })
        .WillOnce([location, ownedDisk] {
            EXPECT_EQ(location->GetState(), NNode::ELocationState::Destroying);
            return MakeFuture(std::vector{ownedDisk});
        });

    const auto& invoker = bootstrap->GetControlInvoker();
    auto manager = New<TLocationManager>(bootstrap.Get(), chunkStore, invoker, provider);
    auto uuid = location->GetUuid();
    ASSERT_THAT(
        WaitFor(manager->DisableChunkLocations({uuid}))
            .ValueOrThrow(),
        testing::ElementsAre(uuid));
    WaitForPredicate([&] {
        return location->GetState() == NNode::ELocationState::Disabled;
    }, "Location did not disable");
    ASSERT_THAT(
        WaitFor(manager->DestroyChunkLocations(/*recoverUnlinkedDisks*/ false, {uuid}))
            .ValueOrThrow(),
        testing::ElementsAre(uuid));
    ASSERT_EQ(location->GetState(), NNode::ELocationState::Destroying);

    auto checker = CreateLocationHealthChecker(chunkStore, manager, invoker, /*restartManager*/ nullptr);
    auto config = New<TLocationHealthCheckerDynamicConfig>();
    config->Enabled = true;
    config->HealthCheckPeriod = TDuration::MilliSeconds(50);
    checker->OnDynamicConfigChanged(config);
    checker->Start();
    WaitForPredicate([&] {
        return location->GetState() == NNode::ELocationState::Destroyed;
    }, "Location was not destroyed after its disk returned");
    checker.Reset();
    WaitFor(BIND([] { }).AsyncVia(invoker).Run())
        .ThrowOnError();
    EXPECT_TRUE(testing::Mock::VerifyAndClearExpectations(provider.Get()));
}

////////////////////////////////////////////////////////////////////////////////

struct TGetBlockSetTestCase
{
    int BlockCount = 100;
    int BlockSize = 2_KB;
    int ParallelGetBlockSetCount = 10;
    int BlocksInRequest = 25;
    bool PopulateCache = true;
    bool FetchFromCache = true;
    bool FetchFromDisk = true;
    bool EnableSequentialIORequests = true;
    bool UseProbePutBlocks = false;
    bool PreallocateDiskSpace = false;
    bool WaitPrecedingBlocksReceived = true;
    NIO::EHugeManagerType HugePageManagerType = NIO::EHugeManagerType::Transparent;
    bool EnableHugePageManager = false;
    bool UseDirectIOForReads = false;
    bool UseFairShareIOEngine = false;
    i64 MinRequestSizeToUseHugePages = 1_KB;
};

std::vector<TGetBlockSetTestCase> GenerateGetBlockSetParams()
{
    const auto testCases = GeneratePairwiseCases(9);
    std::vector<TGetBlockSetTestCase> result;
    result.reserve(testCases.size());

    for (const auto& testCase : testCases) {
        TGetBlockSetTestCase getblockSetTestCase;
        getblockSetTestCase.PopulateCache = testCase[0];
        getblockSetTestCase.FetchFromCache = testCase[1];
        getblockSetTestCase.EnableSequentialIORequests = testCase[2];
        getblockSetTestCase.UseProbePutBlocks = testCase[3];
        getblockSetTestCase.WaitPrecedingBlocksReceived = testCase[4];
        getblockSetTestCase.PreallocateDiskSpace = testCase[5];
        getblockSetTestCase.EnableHugePageManager = testCase[6];
        getblockSetTestCase.UseDirectIOForReads = testCase[7];
        getblockSetTestCase.UseFairShareIOEngine = testCase[8];
        result.push_back(getblockSetTestCase);
    }

    return result;
}

////////////////////////////////////////////////////////////////////////////////

class TGetBlockSetTest
    : public TDataNodeTest
    , public ::testing::WithParamInterface<TGetBlockSetTestCase>
{
public:
    TGetBlockSetTest()
        : TDataNodeTest(
            TDataNodeTest::TDataNodeTestParams {
                .IOEngineType = GetParam().UseFairShareIOEngine ? NIO::EIOEngineType::FairShareHierarchical : NIO::EIOEngineType::ThreadPool,
                .HugePageManagerType = GetParam().HugePageManagerType,
                .EnableHugePageManager = GetParam().EnableHugePageManager,
                .UseDirectIOForReads = GetParam().UseDirectIOForReads ? NIO::EDirectIOPolicy::Always : NIO::EDirectIOPolicy::Never,
                .MinRequestSizeToUseHugePages = GetParam().MinRequestSizeToUseHugePages,
                .EnableSequentialIORequests = GetParam().EnableSequentialIORequests,
                .ReadThreadCount = 4,
                .WriteThreadCount = 4,
                .UseProbePutBlocks = GetParam().UseProbePutBlocks,
                .PreallocateDiskSpace = GetParam().PreallocateDiskSpace,
                .WaitPrecedingBlocksReceived = GetParam().WaitPrecedingBlocksReceived,
            })
    { }
};

////////////////////////////////////////////////////////////////////////////////

struct TGetBlockSetGapTestCase
{
    int BlockCount = 40;
    int BlockSize = 1_KB;
    bool PopulateCache = true;
    bool FetchFromCache = true;
    bool FetchFromDisk = true;
    bool EnableSequentialIORequests = true;
    i64 CoalescedReadMaxGapSize = 0;
};

////////////////////////////////////////////////////////////////////////////////

class TGetBlockSetGapTest
    : public TDataNodeTest
    , public ::testing::WithParamInterface<TGetBlockSetGapTestCase>
{
public:
    TGetBlockSetGapTest()
        : TDataNodeTest(
            TDataNodeTest::TDataNodeTestParams {
                .EnableSequentialIORequests = GetParam().EnableSequentialIORequests,
                .CoalescedReadMaxGapSize = GetParam().CoalescedReadMaxGapSize,
                .ReadThreadCount = 4,
                .WriteThreadCount = 4,
            })
    { }
};

////////////////////////////////////////////////////////////////////////////////

class TGetBlockSetBatchTest
    : public TDataNodeTest
{
public:
    TGetBlockSetBatchTest()
        : TDataNodeTest(
            TDataNodeTest::TDataNodeTestParams {
                .EnableSequentialIORequests = true,
                .ReadIORequestsMode = EReadIORequestsMode::Batched,
                .CoalescedReadMaxGapSize = 0,
                .ReadThreadCount = 4,
                .WriteThreadCount = 4,
            })
    { }

    auto ReadBlocksWithLimits(
        int maxInFlightReadRequestCount,
        i64 maxInFlightReadDataSize,
        TDuration readDelay,
        int blockCount = 8,
        int blockSize = 1_KB)
    {
        TSessionId sessionId(
            MakeRandomId(EObjectType::Chunk, TCellTag(0xf003)),
            GenericMediumIndex);
        FillWithRandomBlocks(sessionId, blockCount, blockSize);

        std::vector<int> blockIndices(blockCount / 2);
        for (int index = 0; index < std::ssize(blockIndices); ++index) {
            blockIndices[index] = index * 2;
        }

        auto dynamicConfig = GetDataNodeBootstrap()->GetDynamicConfigManager()->GetConfig()->DataNode;
        dynamicConfig->MaxInFlightReadRequestCount = maxInFlightReadRequestCount;
        dynamicConfig->MaxInFlightReadDataSize = maxInFlightReadDataSize;
        dynamicConfig->TestingOptions->BlockReadTimeoutFraction = 0.25;
        dynamicConfig->TestingOptions->DelayBeforeBlobChunkRead = readDelay;

        return WaitFor(GetBlockSet(
            sessionId.ChunkId,
            blockIndices,
            /*populateCache*/ false,
            /*fetchFromCache*/ false,
            /*fetchFromDisk*/ true,
            /*workloadDescriptor*/ {},
            /*requestTimeout*/ TDuration::Seconds(8)))
            .ValueOrThrow();
    }
};

////////////////////////////////////////////////////////////////////////////////

TEST(TReadIORequestsModeTest, FallsBackToLegacySetting)
{
    auto config = New<TDataNodeConfig>();
    auto dynamicConfig = New<TDataNodeDynamicConfig>();

    config->EnableSequentialIORequests = true;
    EXPECT_EQ(GetReadIORequestsMode(config, dynamicConfig), EReadIORequestsMode::Sequential);

    dynamicConfig->EnableSequentialIORequests = false;
    EXPECT_EQ(GetReadIORequestsMode(config, dynamicConfig), EReadIORequestsMode::Parallel);
}

TEST(TReadIORequestsModeTest, ExplicitModeHasPriority)
{
    auto config = New<TDataNodeConfig>();
    auto dynamicConfig = New<TDataNodeDynamicConfig>();

    config->EnableSequentialIORequests = true;
    config->ReadIORequestsMode = EReadIORequestsMode::Batched;
    dynamicConfig->EnableSequentialIORequests = false;
    EXPECT_EQ(GetReadIORequestsMode(config, dynamicConfig), EReadIORequestsMode::Batched);

    dynamicConfig->ReadIORequestsMode = EReadIORequestsMode::Parallel;
    EXPECT_EQ(GetReadIORequestsMode(config, dynamicConfig), EReadIORequestsMode::Parallel);
}

////////////////////////////////////////////////////////////////////////////////

struct TIOWeightTestCase
{
    std::vector<double> IOWeights = {1., 1.};
    std::vector<int> SessionCountLimits = {128, 128};
};

////////////////////////////////////////////////////////////////////////////////

class TIOWeightTest
    : public TDataNodeTest
    , public ::testing::WithParamInterface<TIOWeightTestCase>
{
public:
    TIOWeightTest()
        : TDataNodeTest(
            TDataNodeTest::TDataNodeTestParams {
                .ReadThreadCount = 4,
                .WriteThreadCount = 4,
                .ChooseLocationBasedOnIOWeight = true,
                .IOWeights = GetParam().IOWeights,
                .SessionCountLimits = GetParam().SessionCountLimits,
            })
    { }
};

////////////////////////////////////////////////////////////////////////////////

struct TSkipWriteThrottlingLocationsTestCase
{
    std::vector<double> IOWeights = {1., 1.};
    std::vector<int> SessionCountLimits = {128, 128};
    bool SkipWriteThrottlingLocations = false;
    bool AlwaysThrottleLocation = false;
};

////////////////////////////////////////////////////////////////////////////////

class TSkipWriteThrottlingLocationsTest
    : public TDataNodeTest
    , public ::testing::WithParamInterface<TSkipWriteThrottlingLocationsTestCase>
{
public:
    TSkipWriteThrottlingLocationsTest()
        : TDataNodeTest(
            TDataNodeTest::TDataNodeTestParams {
                .ReadThreadCount = 4,
                .WriteThreadCount = 4,
                .ChooseLocationBasedOnIOWeight = true,
                .IOWeights = GetParam().IOWeights,
                .SessionCountLimits = GetParam().SessionCountLimits,
                .SkipWriteThrottlingLocations = GetParam().SkipWriteThrottlingLocations,
                .AlwaysThrottleLocation = GetParam().AlwaysThrottleLocation,
            })
    { }
};

////////////////////////////////////////////////////////////////////////////////

struct TWriteTestCase
{
    int BlockCount = 40;
    int BlockSize = 1_KB;
    bool UseProbePutBlocks = false;
    bool EnableProbePutBlocksFairShare = false;
    bool PreallocateDiskSpace = false;
    bool UseDirectIo = false;
};

////////////////////////////////////////////////////////////////////////////////

std::vector<TWriteTestCase> GenerateWriteTestParams()
{
    const std::vector<std::vector<bool>> testCases = GeneratePairwiseCases(3);
    std::vector<TWriteTestCase> result;
    result.reserve(testCases.size());

    for (const auto& testCase : testCases) {
        TWriteTestCase writeTestCase;
        writeTestCase.UseProbePutBlocks = testCase[0];
        writeTestCase.PreallocateDiskSpace = testCase[1];
        writeTestCase.UseDirectIo = testCase[2];
        result.push_back(writeTestCase);
    }

    result.push_back(TWriteTestCase{
        .UseProbePutBlocks = true,
        .EnableProbePutBlocksFairShare = true,
    });

    return result;
}

////////////////////////////////////////////////////////////////////////////////

class TJournalChunkWorkloadCategoryTest
    : public TDataNodeTest
    , public ::testing::WithParamInterface<EWorkloadCategory>
{ };

////////////////////////////////////////////////////////////////////////////////

class TWriteTest
    : public TDataNodeTest
    , public ::testing::WithParamInterface<TWriteTestCase>
{
public:
    TWriteTest()
        : TDataNodeTest(
            TDataNodeTest::TDataNodeTestParams {
                .EnableHugePageManager = GetParam().UseDirectIo,
                .UseDirectIOForWrites = NIO::EDirectIOPolicy::OnDemand,
                .ReadThreadCount = 4,
                .WriteThreadCount = 4,
                .UseProbePutBlocks = GetParam().UseProbePutBlocks,
                .EnableProbePutBlocksFairShare = GetParam().EnableProbePutBlocksFairShare,
                .PreallocateDiskSpace = GetParam().PreallocateDiskSpace,
            })
    { }
};

////////////////////////////////////////////////////////////////////////////////

struct TFairShareHierarchicalTestCase
{
    std::vector<EWorkloadCategory> WorkloadCategories;
    TEnumIndexedArray<EWorkloadCategory, std::optional<double>> FairShareWorkloadCategoryWeights;
};

////////////////////////////////////////////////////////////////////////////////

class TFairShareHierarchicalTest
    : public TDataNodeTest
    , public ::testing::WithParamInterface<TFairShareHierarchicalTestCase>
{
public:
    TFairShareHierarchicalTest()
        : TDataNodeTest(
            TDataNodeTest::TDataNodeTestParams {
                .IOEngineType = NIO::EIOEngineType::FairShareHierarchical,
                .ReadThreadCount = 4,
                .WriteThreadCount = 4,
                .FairShareWorkloadCategoryWeights = GetParam().FairShareWorkloadCategoryWeights,
                .DelayBeforePerformPutBlocks = TDuration::Seconds(0),
            })
    { }

    void TearDown() override
    {
        ShouldStop_ = true;
        auto sessionErrors = WaitFor(AllSet(WriteSessions_))
            .ValueOrThrow();
        for (const auto& error : sessionErrors) {
            EXPECT_TRUE(error.IsOK()) << ToString(error);
        }

        TDataNodeTest::TearDown();
    }

    // Continuously writes chunks until ShouldStop_ is set. Used to guarantee all categories
    // remain active at the moment of measurement, regardless of relative bandwidth.
    void GenerateContinuousWriteWorkload(
        int blockCount,
        int blockSize,
        TWorkloadDescriptor workloadDescriptor,
        int sessionCount)
    {
        auto runSession = BIND([=, this] {
            TSessionId sessionId(MakeRandomId(EObjectType::Chunk, TCellTag(0xf003)), GenericMediumIndex);
            WaitFor(StartChunk(sessionId, /*useProbePutBlocks*/ false, /*preallocateDiskSpace*/ false, /*useDirectIo*/ false, workloadDescriptor))
                .ThrowOnError();
            auto blocks = CreateBlocks(blockCount, blockSize, Generator_);
            int blockIndex = 0;
            auto cummulativeBlockSize = CalculateCummulativeBlockSize(blocks);
            auto allCummulativeBlockSize = cummulativeBlockSize;
            while (!ShouldStop_.load()) {
                WaitFor(PutBlocks(sessionId, blocks, blockIndex, allCummulativeBlockSize).AsVoid())
                    .ThrowOnError();
                WaitFor(FlushBlocks(sessionId, blockIndex + blockCount - 1))
                    .ThrowOnError();
                blockIndex += blockCount;
                allCummulativeBlockSize += cummulativeBlockSize;
            }
            WaitFor(FinishChunk(sessionId, blockIndex))
                .ThrowOnError();
        });

        for (int i = 0; i < sessionCount; ++i) {
            WriteSessions_.push_back(runSession.AsyncVia(ThreadPool_->GetInvoker()).Run());
        }
    }

    TError CheckVerifyBucketTree(const TEnumIndexedArray<EWorkloadCategory, std::optional<double>>& workloadCategoryToWeight)
    {
        double sumWeight = 0;
        for (const auto& weight : workloadCategoryToWeight) {
            if (weight) {
                sumWeight += *weight;
            }
        }

        // Nothing to verify (e.g. the empty test case): pass trivially.
        if (sumWeight == 0) {
            return TError();
        }

        auto rootBucket = GetFairShareHierarchicalScheduler()->GetBucket({});
        if (!rootBucket) {
            return TError("Root bucket is missing");
        }

        auto rootRequestWindowSize = rootBucket->RequestWindowSize.load();
        auto rootSlotWindowSize = rootBucket->SlotWindowSize.load();
        if (rootRequestWindowSize <= 0 || rootSlotWindowSize <= 0) {
            return TError("Root windows are not filled yet")
                .With("request_window_size", rootRequestWindowSize)
                .With("slot_window_size", rootSlotWindowSize);
        }

        constexpr double WeightTolerance = 0.05;
        constexpr double ShareTolerance = 0.15;

        for (auto category : TEnumTraits<EWorkloadCategory>::GetDomainValues()) {
            if (!workloadCategoryToWeight[category]) {
                continue;
            }

            auto weight = *workloadCategoryToWeight[category];

            auto currentBucket = GetBucket(category);
            if (!currentBucket) {
                return TError("Bucket for category %Qlv is missing", category);
            }

            auto requestWindowLogCount = currentBucket->RequestWindowLogCount.load();
            auto summaryRequestWeight = currentBucket->SummaryRequestWeight.load();
            auto requestWindowSize = currentBucket->RequestWindowSize.load();
            auto slotWindowSize = currentBucket->SlotWindowSize.load();

            if (requestWindowLogCount <= 0) {
                return TError("Request window for category %Qlv is empty", category);
            }

            auto avgWeight = summaryRequestWeight / requestWindowLogCount;
            if (std::abs(avgWeight - weight) > WeightTolerance) {
                return TError("Average request weight mismatch for category %Qlv: expected %v, got %v",
                    category,
                    weight,
                    avgWeight);
            }

            auto expectedShare = weight / sumWeight;

            auto requestShare = 1.0 * requestWindowSize / rootRequestWindowSize;
            if (std::abs(requestShare - expectedShare) > ShareTolerance) {
                return TError("Request window share mismatch for category %Qlv: expected %v, got %v",
                    category,
                    expectedShare,
                    requestShare);
            }

            auto slotShare = 1.0 * slotWindowSize / rootSlotWindowSize;
            if (std::abs(slotShare - expectedShare) > ShareTolerance) {
                return TError("Slot window share mismatch for category %Qlv: expected %v, got %v",
                    category,
                    expectedShare,
                    slotShare);
            }
        }

        return TError();
    }

    void VerifyRequestWindowSize(TWorkloadDescriptor workloadDescriptor = {})
    {
        auto bucket = GetBucket(workloadDescriptor);
        YT_VERIFY(bucket);
        EXPECT_NE(0, bucket->RequestWindowSize);
    }

    const TFairShareHierarchicalSchedulerPtr<std::string>& GetFairShareHierarchicalScheduler()
    {
        return GetDataNodeBootstrap()->GetFairShareHierarchicalScheduler();
    }

    TFairShareHierarchicalScheduler<std::string>::TFairShareHierarchicalSlotQueueBucketNodePtr GetBucket(TWorkloadDescriptor workloadDescriptor)
    {
        return GetFairShareHierarchicalScheduler()->GetBucket({ToString(workloadDescriptor.Category)});
    }

private:
    TRandomGenerator Generator_{RandomNumber<ui64>()};
    IThreadPoolPtr ThreadPool_ = CreateThreadPool(16, "WriteGenerator");
    std::vector<TFuture<void>> WriteSessions_;
    std::atomic<bool> ShouldStop_{false};
};

////////////////////////////////////////////////////////////////////////////////

TEST_P(TFairShareHierarchicalTest, DISABLED_StressTest)
{
    int blockCount = 80;
    auto blockSize = 1_MB;
    int writesPerCategory = 5;
    auto workloadCategories = GetParam().WorkloadCategories;
    auto workloadCategoriesWeights = GetParam().FairShareWorkloadCategoryWeights;

    {
        auto schedulerConfig = GetDataNodeBootstrap()->GetDynamicConfigManager()->GetConfig()->FairShareHierarchicalScheduler;
        schedulerConfig->WindowSize = TDuration::Seconds(10);
        GetFairShareHierarchicalScheduler()->Reconfigure(schedulerConfig);
    }

    for (const auto& workloadCategory : workloadCategories) {
        TWorkloadDescriptor workload(workloadCategory);
        GenerateContinuousWriteWorkload(blockCount, blockSize, workload, writesPerCategory);
    }

    constexpr int MinWarmupLogCount = 80;
    bool allWarm = false;
    auto warmupDeadline = TInstant::Now() + TDuration::Seconds(30);
    while (TInstant::Now() < warmupDeadline) {
        allWarm = std::all_of(
            workloadCategories.begin(),
            workloadCategories.end(),
            [&, this](EWorkloadCategory category) {
                TWorkloadDescriptor workload(category);
                auto bucket = GetBucket(workload);
                return bucket && bucket->RequestWindowLogCount.load() >= MinWarmupLogCount;
            });
        if (allWarm) {
            break;
        }
        TDelayedExecutor::WaitForDuration(TDuration::MilliSeconds(100));
    }

    ASSERT_TRUE(allWarm) << "Workload categories did not warm up before the deadline";

    TStringStream output;
    NYson::TBufferedYsonWriter writer(&output, NYson::EYsonFormat::Pretty, NYson::EYsonType::MapFragment);
    GetFairShareHierarchicalScheduler()->BuildOrchid(&writer);
    writer.Flush();
    YT_TLOG_DEBUG("Orchid built")
        .With("Orchid", NYson::TYsonString(output.Str(), NYson::EYsonType::MapFragment));

    for (const auto& workloadCategory : workloadCategories) {
        TWorkloadDescriptor workload(workloadCategory);
        VerifyRequestWindowSize(workload);
    }

    constexpr int RequiredStableHits = 3;
    auto convergeDeadline = TInstant::Now() + TDuration::Seconds(30);
    int stableHits = 0;
    TError lastMismatch;
    while (TInstant::Now() < convergeDeadline && stableHits < RequiredStableHits) {
        TDelayedExecutor::WaitForDuration(TDuration::MilliSeconds(200));
        lastMismatch = CheckVerifyBucketTree(workloadCategoriesWeights);
        stableHits = lastMismatch.IsOK() ? stableHits + 1 : 0;
    }
    EXPECT_GE(stableHits, RequiredStableHits)
        << "Bucket tree did not converge to configured weights: " << ToString(lastMismatch);
}

TEST_P(TFairShareHierarchicalTest, WriteReadTest)
{
    TSessionId sessionId(MakeRandomId(EObjectType::Chunk, TCellTag(0xf003)), GenericMediumIndex);
    TRandomGenerator generator(42);
    int blockCount = 50;
    auto blockSize = 1_MB;
    auto blocks = FillWithRandomBlocks(sessionId, blockCount, blockSize);

    VerifyRequestWindowSize();

    int getBlockSetCount = 10;
    std::vector<TFuture<void>> getBlockSetFutures;
    getBlockSetFutures.reserve(getBlockSetCount);
    for (int i = 0; i < getBlockSetCount; ++i) {
        auto blockIndices = GenerateRandomBlockIdsWithOrder(0, blocks.size() - 1, 2, generator);
        std::vector<TBlock> fetchedBlocks(blockIndices.size());
        for (int j = 0; j < std::ssize(blockIndices); ++j) {
            fetchedBlocks[j] = blocks[blockIndices[j]];
        }
        auto future = GetBlockSet(sessionId.ChunkId, blockIndices, /*populateCache*/ true, /*fetchFromCache*/ false, /*fetchFromDisk*/ true)
            .Apply(BIND([fetchedBlocks = std::move(fetchedBlocks)] (const TIntrusivePtr<TTypedClientResponse<TRspGetBlockSet>>& response) {
                if (response->disk_throttling() || response->net_throttling()) {
                    return;
                }
                auto gotBlocks = GetRpcAttachedBlocks(response);
                EXPECT_EQ(gotBlocks.size(), fetchedBlocks.size());
                EXPECT_EQ(BlocksToChecksums(gotBlocks), BlocksToChecksums(fetchedBlocks));
            }));
        getBlockSetFutures.push_back(std::move(future));
    }

    auto allSucceededGetBlockSetFutures = AllSucceeded(getBlockSetFutures);
    EXPECT_TRUE(allSucceededGetBlockSetFutures.BlockingWait(TDuration::Seconds(60)));
    auto getBlockSetFuturesResult = allSucceededGetBlockSetFutures.TryGet();
    EXPECT_TRUE(getBlockSetFuturesResult.has_value());
    EXPECT_TRUE(getBlockSetFuturesResult.has_value() && getBlockSetFuturesResult->IsOK());

    VerifyRequestWindowSize();
}

INSTANTIATE_TEST_SUITE_P(
    TFairShareHierarchicalTest,
    TFairShareHierarchicalTest,
    ::testing::Values(
        TFairShareHierarchicalTestCase{ },
        TFairShareHierarchicalTestCase{
            .WorkloadCategories = {
                EWorkloadCategory::UserBatch,
                EWorkloadCategory::UserInteractive,
            },
            .FairShareWorkloadCategoryWeights = {
                {EWorkloadCategory::UserBatch, 1},
                {EWorkloadCategory::UserInteractive, 2},
            },
        }
    )
);

////////////////////////////////////////////////////////////////////////////////

TEST_F(TDataNodeTest, BuildsBucketTagsWithDefaultWeights)
{
    const auto& locations = GetDataNodeBootstrap()->GetChunkStore()->Locations();
    ASSERT_EQ(locations.size(), 1u);
    const auto& location = locations.front();

    auto weightedTags = location->BuildFairShareTags(
        EWorkloadCategory::UserBatch,
        NIO::MakeIOFairShareState(/*ioConsumed*/ 0, /*ioFairShareWeight*/ 0.0));
    ASSERT_EQ(weightedTags.size(), 2u);
    EXPECT_EQ(weightedTags[1].first, "weighted");
    EXPECT_EQ(weightedTags[1].second, 1.0);

    auto unweightedTags = location->BuildFairShareTags(
        EWorkloadCategory::UserBatch,
        /*fairShareState*/ {});
    ASSERT_EQ(unweightedTags.size(), 2u);
    EXPECT_EQ(unweightedTags[1].first, "unweighted");
    EXPECT_EQ(unweightedTags[1].second, 1.0);
}

class TZeroBucketWeightTest
    : public TDataNodeTest
{
public:
    TZeroBucketWeightTest()
        : TDataNodeTest(TDataNodeTestParams{
            .WeightedRequestWeight = 0.0,
            .UnweightedRequestWeight = 0.0,
        })
    { }
};

TEST_F(TZeroBucketWeightTest, AcceptsZeroWeights)
{
    const auto& locations = GetDataNodeBootstrap()->GetChunkStore()->Locations();
    ASSERT_EQ(locations.size(), 1u);
    const auto& location = locations.front();

    auto weightedTags = location->BuildFairShareTags(
        EWorkloadCategory::UserBatch,
        NIO::MakeIOFairShareState(/*ioConsumed*/ 0, /*ioFairShareWeight*/ 0.0));
    ASSERT_EQ(weightedTags.size(), 2u);
    EXPECT_EQ(weightedTags[1].first, "weighted");
    EXPECT_EQ(weightedTags[1].second, 0.0);

    auto unweightedTags = location->BuildFairShareTags(
        EWorkloadCategory::UserBatch,
        /*fairShareState*/ {});
    ASSERT_EQ(unweightedTags.size(), 2u);
    EXPECT_EQ(unweightedTags[1].first, "unweighted");
    EXPECT_EQ(unweightedTags[1].second, 0.0);
}

////////////////////////////////////////////////////////////////////////////////

TEST_F(TDataNodeTest, TotalMemoryLimitOnlyThrottlesWritesThatExtendBlockWindow)
{
    const auto& locations = GetDataNodeBootstrap()->GetChunkStore()->Locations();
    ASSERT_EQ(locations.size(), 1u);
    const auto& location = locations.front();
    const TWorkloadDescriptor workload(EWorkloadCategory::SystemReplication);

    // Only the sum of pending reads and writes exceeds the location limit.
    auto readGuard = location->AcquireLocationMemory(
        /*memoryGuard*/ {},
        EIODirection::Read,
        workload,
        location->GetTotalMemoryLimit() - 1_KB);
    auto writeGuard = location->AcquireLocationMemory(
        /*memoryGuard*/ {},
        EIODirection::Write,
        workload,
        2_KB);

    auto extension = location->CheckWriteThrottling(workload, /*blocksWindowShifted*/ true, /*withProbing*/ false);
    EXPECT_EQ(extension.Reason, ELocationWriteThrottlingReason::TotalMemoryLimitExceeded);

    auto gap = location->CheckWriteThrottling(workload, /*blocksWindowShifted*/ false, /*withProbing*/ false);
    EXPECT_TRUE(gap.Error.IsOK());
    EXPECT_FALSE(gap.IsEnabled());
}

TEST_F(TDataNodeTest, ColdChunkMetaReadRespectsPendingDiskReadLimit)
{
    constexpr auto MemoryCategory = EMemoryCategory::PendingDiskRead;
    constexpr i64 LowLimit = 1;

    TSessionId sessionId(MakeRandomId(EObjectType::Chunk, TCellTag(0xf003)), GenericMediumIndex);
    FillWithRandomBlocks(sessionId, /*blockCount*/ 1, /*blockSize*/ 4_KB);

    const auto& metaManager = GetDataNodeBootstrap()->GetChunkMetaManager();
    metaManager->RemoveCachedMeta(sessionId.ChunkId);
    ASSERT_FALSE(metaManager->FindCachedMeta(sessionId.ChunkId));

    const auto& tracker = GetDataNodeBootstrap()->GetNodeMemoryUsageTracker();
    auto originalLimit = tracker->GetExplicitLimit(MemoryCategory);
    TWorkloadDescriptor workload(EWorkloadCategory::UserInteractive);
    tracker->SetCategoryLimit(MemoryCategory, LowLimit);
    auto error = WaitFor(GetChunkMeta(sessionId.ChunkId, workload).AsVoid());
    tracker->SetCategoryLimit(MemoryCategory, originalLimit);

    ASSERT_FALSE(error.IsOK());
    auto memoryError = error.FindMatching([] (const TError& inner) {
        return inner.Attributes().Contains("bytes_requested");
    });
    ASSERT_TRUE(memoryError) << ToString(error);
    EXPECT_THAT(memoryError->GetMessage(), ::testing::HasSubstr(Format("%lv", MemoryCategory)));
    EXPECT_LE(memoryError->Attributes().Get<i64>("bytes_free"), LowLimit);
    auto bytesRequested = memoryError->Attributes().Get<i64>("bytes_requested");
    ASSERT_GT(bytesRequested, LowLimit);

    auto response = WaitFor(GetChunkMeta(sessionId.ChunkId, workload).AsUnique())
        .ValueOrThrow();
    ASSERT_TRUE(response->has_chunk_meta());
    EXPECT_EQ(response->chunk_reader_statistics().meta_bytes_read_from_disk(), bytesRequested);
}

TEST_F(TDataNodeTest, TracksChunkMetaRpcResponse)
{
    TSessionId sessionId(MakeRandomId(EObjectType::Chunk, TCellTag(0xf003)), GenericMediumIndex);
    FillWithRandomBlocks(sessionId, /*blockCount*/ 1, /*blockSize*/ 4_KB);
    auto tracker = New<TTestNodeMemoryTracker>(/*limit*/ 0);
    SetRpcMemoryUsageTracker(tracker);
    ConfigureRpcService(NYson::TYsonStringBuf("{pooled=%true;methods={GetChunkMeta={pooled=%true}}}"));

    using TResponse = NChunkClient::NProto::TRspGetChunkMeta;
    auto& responsePool = ObjectPool<TTypedServiceResponse<TResponse>, TPooledTypedResponseTraits<TResponse>>();
    responsePool.Release(responsePool.GetSize());

    auto response = WaitFor(GetChunkMeta(sessionId.ChunkId, TWorkloadDescriptor(EWorkloadCategory::UserInteractive)).AsUnique())
        .ValueOrThrow();
    ASSERT_TRUE(response->has_chunk_meta());
    ASSERT_TRUE(HasProtoExtension<TBlocksExt>(response->chunk_meta().extensions()));

    auto body = response->GetResponseMessage()[1];
    auto bodySize = std::ssize(body);
    EXPECT_GT(tracker->GetTotalUsage(), bodySize + static_cast<i64>(response->ByteSizeLong()));
    response.Reset();
    WaitForPredicate([&] { return tracker->GetUsed() == bodySize; }, "Only the serialized response should remain tracked");
    EXPECT_EQ(responsePool.GetSize(), 0);
    body.Reset();
    WaitForPredicate([&] { return tracker->GetUsed() == 0; }, "Serialized response was not released");
}

TEST_F(TDataNodeTest, RoutesBlobIOByFairShareStatePresence)
{
    constexpr int BlockSize = 64_KB;

    TRandomGenerator generator(42);
    auto blocks = CreateBlocks(/*blockCount*/ 1, BlockSize, generator);
    auto cumulativeBlockSize = CalculateCummulativeBlockSize(blocks);
    TSessionId sessionId(
        MakeRandomId(EObjectType::Chunk, TCellTag(0xf003)),
        GenericMediumIndex);

    WaitFor(StartChunk(
        sessionId,
        /*useProbePutBlocks*/ false,
        /*preallocateDiskSpace*/ false,
        /*useDirectIo*/ false,
        TWorkloadDescriptor(EWorkloadCategory::UserBatch)))
        .ThrowOnError();
    WaitFor(PutBlocks(
        sessionId,
        blocks,
        /*firstBlockIndex*/ 0,
        cumulativeBlockSize,
        /*populateCache*/ false,
        /*ioConsumed*/ 0,
        /*ioFairShareWeight*/ 1.0))
        .ThrowOnError();
    WaitFor(FlushBlocks(sessionId, /*blockIndex*/ 0)).ThrowOnError();
    WaitFor(FinishChunk(sessionId, /*blockCount*/ 1)).ThrowOnError();

    const auto& scheduler = GetDataNodeBootstrap()->GetFairShareHierarchicalScheduler();
    EXPECT_TRUE(scheduler->GetBucket({
        ToString(EWorkloadCategory::UserBatch),
        "weighted",
    }));
    EXPECT_TRUE(scheduler->GetBucket({
        ToString(EWorkloadCategory::UserBatch),
        "unweighted",
    }));

    GetDataNodeBootstrap()->GetChunkMetaManager()->RemoveCachedMeta(sessionId.ChunkId);
    WaitFor(GetChunkMeta(
        sessionId.ChunkId,
        TWorkloadDescriptor(EWorkloadCategory::UserInteractive),
        /*ioConsumed*/ 0,
        /*ioFairShareWeight*/ 1.0))
        .ThrowOnError();
    EXPECT_TRUE(scheduler->GetBucket({
        ToString(EWorkloadCategory::UserInteractive),
        "weighted",
    }));

    WaitFor(GetBlockSet(
        sessionId.ChunkId,
        /*blockIndices*/ {0},
        /*populateCache*/ false,
        /*fetchFromCache*/ false,
        /*fetchFromDisk*/ true,
        TWorkloadDescriptor(EWorkloadCategory::UserRealtime)))
        .ThrowOnError();
    EXPECT_TRUE(scheduler->GetBucket({
        ToString(EWorkloadCategory::UserRealtime),
        "unweighted",
    }));
}

////////////////////////////////////////////////////////////////////////////////

class TProbePutBlocksFairShareTest
    : public TDataNodeTest
{
public:
    struct TWindowCounters
    {
        i64 SlotWindowSize = 0;
        i64 RequestWindowSize = 0;
        i64 SlotWindowLogCount = 0;
        i64 RequestWindowLogCount = 0;
    };

    explicit TProbePutBlocksFairShareTest(
        i64 writeMemoryLimit = 128_MB,
        double weightedRequestWeight = 1.0,
        double unweightedRequestWeight = 1.0)
        : TDataNodeTest(TDataNodeTestParams{
            .IOEngineType = NIO::EIOEngineType::FairShareHierarchical,
            .ReadThreadCount = 4,
            .WriteThreadCount = 4,
            .WriteMemoryLimit = writeMemoryLimit,
            .UseProbePutBlocks = true,
            .EnableProbePutBlocksFairShare = true,
            .FairShareWorkloadCategoryWeights = {
                {EWorkloadCategory::UserBatch, 1},
                {EWorkloadCategory::UserInteractive, 2},
                {EWorkloadCategory::UserRealtime, 4}
            },
            .WeightedRequestWeight = weightedRequestWeight,
            .UnweightedRequestWeight = unweightedRequestWeight,
            .DelayBeforePerformPutBlocks = TDuration::Zero(),
        })
    { }

    void SetUp() override
    {
        TDataNodeTest::SetUp();

        auto schedulerConfig = GetDataNodeBootstrap()
            ->GetDynamicConfigManager()
            ->GetConfig()
            ->FairShareHierarchicalScheduler;
        schedulerConfig->WindowSize = TDuration::Minutes(1);
        GetFairShareHierarchicalScheduler()->Reconfigure(schedulerConfig);
    }

    TWindowCounters GetWindowCounters(const std::vector<std::string>& tags) const
    {
        auto bucket = GetFairShareHierarchicalScheduler()->GetBucket(tags);
        if (!bucket) {
            return {};
        }

        return {
            .SlotWindowSize = bucket->SlotWindowSize.load(),
            .RequestWindowSize = bucket->RequestWindowSize.load(),
            .SlotWindowLogCount = bucket->SlotWindowLogCount.load(),
            .RequestWindowLogCount = bucket->RequestWindowLogCount.load(),
        };
    }

    TWindowCounters GetWindowCounters(EWorkloadCategory category) const
    {
        return GetWindowCounters({ToString(category)});
    }

    void ProbeAndExpectApproval(const TSessionId& sessionId, i64 cumulativeBlockSize)
    {
        auto response = WaitFor(ProbePutBlocks(sessionId, cumulativeBlockSize))
            .ValueOrThrow();
        const auto approvedCumulativeBlockSize = response->probe_put_blocks_state().approved_cumulative_block_size();
        EXPECT_EQ(cumulativeBlockSize, approvedCumulativeBlockSize);
    }

    TSessionId StartProbingSession(EWorkloadCategory category)
    {
        TSessionId sessionId(MakeRandomId(EObjectType::Chunk, TCellTag(0xf003)), GenericMediumIndex);
        WaitFor(StartChunk(
            sessionId,
            /*useProbePutBlocks*/ true,
            /*preallocateDiskSpace*/ false,
            /*useDirectIo*/ false,
            TWorkloadDescriptor(category)))
            .ThrowOnError();
        return sessionId;
    }

    const TFairShareHierarchicalSchedulerPtr<std::string>& GetFairShareHierarchicalScheduler() const
    {
        return GetDataNodeBootstrap()->GetFairShareHierarchicalScheduler();
    }

    TSessionId SubmitProbeRequests(
        i64 blockSize,
        int requestCount,
        EWorkloadCategory category,
        std::optional<i64> ioConsumed = {},
        std::optional<double> ioFairShareWeight = {})
    {
        auto sessionId = StartProbingSession(category);

        for (int i = 0; i < requestCount; i++) {
            const i64 cumulativeSize = (i + 1) * blockSize;
            WaitFor(ProbePutBlocks(
                sessionId,
                cumulativeSize,
                ioConsumed,
                ioFairShareWeight))
                .ThrowOnError();
        }
        return sessionId;
    }
};

class TProbePutBlocksPriorityTest : public TProbePutBlocksFairShareTest
{
public:
    TProbePutBlocksPriorityTest() : TProbePutBlocksFairShareTest(1_MB) {}
};

class TZeroWeightProbePutBlocksPriorityTest
    : public TProbePutBlocksFairShareTest
{
public:
    TZeroWeightProbePutBlocksPriorityTest()
        : TProbePutBlocksFairShareTest(
            /*writeMemoryLimit*/ 1_MB,
            /*weightedRequestWeight*/ 1.0,
            /*unweightedRequestWeight*/ 0.0)
    { }
};

TEST_F(TProbePutBlocksFairShareTest, RoutesRequestsByFairShareStatePresence)
{
    auto weightedSession = StartProbingSession(EWorkloadCategory::UserBatch);
    WaitFor(ProbePutBlocks(
        weightedSession,
        1_MB,
        /*ioConsumed*/ 0,
        /*ioFairShareWeight*/ 1.0))
        .ThrowOnError();

    auto unweightedSession = StartProbingSession(EWorkloadCategory::UserInteractive);
    WaitFor(ProbePutBlocks(unweightedSession, 1_MB))
        .ThrowOnError();

    auto onlyConsumedSession = StartProbingSession(EWorkloadCategory::UserRealtime);
    WaitFor(ProbePutBlocks(
        onlyConsumedSession,
        1_MB,
        /*ioConsumed*/ 0,
        /*ioFairShareWeight*/ {}))
        .ThrowOnError();

    auto onlyWeightSession = StartProbingSession(EWorkloadCategory::SystemReplication);
    WaitFor(ProbePutBlocks(
        onlyWeightSession,
        1_MB,
        /*ioConsumed*/ {},
        /*ioFairShareWeight*/ 1.0))
        .ThrowOnError();

    EXPECT_TRUE(GetFairShareHierarchicalScheduler()->GetBucket({
        ToString(EWorkloadCategory::UserBatch),
        "weighted",
    }));
    EXPECT_TRUE(GetFairShareHierarchicalScheduler()->GetBucket({
        ToString(EWorkloadCategory::UserInteractive),
        "unweighted",
    }));
    EXPECT_TRUE(GetFairShareHierarchicalScheduler()->GetBucket({
        ToString(EWorkloadCategory::UserRealtime),
        "unweighted",
    }));
    EXPECT_TRUE(GetFairShareHierarchicalScheduler()->GetBucket({
        ToString(EWorkloadCategory::SystemReplication),
        "unweighted",
    }));

    WaitFor(CancelChunk(weightedSession)).ThrowOnError();
    WaitFor(CancelChunk(unweightedSession)).ThrowOnError();
    WaitFor(CancelChunk(onlyConsumedSession)).ThrowOnError();
    WaitFor(CancelChunk(onlyWeightSession)).ThrowOnError();
}

TEST_F(TProbePutBlocksPriorityTest,
    WorkloadFairShareTest)
{
    const auto& locations = GetDataNodeBootstrap()->GetChunkStore()->Locations();
    ASSERT_EQ(locations.size(), 1u);
    const TStoreLocationPtr& location = locations.front();

    const i64 writeMemoryLimit = location->GetWriteMemoryLimit();
    ASSERT_GT(writeMemoryLimit, 0);

    const auto blockerSession =
        StartProbingSession(EWorkloadCategory::SystemMerge);

    ProbeAndExpectApproval(blockerSession, writeMemoryLimit);

    constexpr int ProbeRequestCount = 512;
    ASSERT_GE(writeMemoryLimit, ProbeRequestCount);

    const auto batchSession = SubmitProbeRequests(writeMemoryLimit / ProbeRequestCount, ProbeRequestCount, EWorkloadCategory::UserBatch);
    const auto realtimeSession = SubmitProbeRequests(writeMemoryLimit / ProbeRequestCount, ProbeRequestCount, EWorkloadCategory::UserRealtime);

    // Both suppliers now have a backlog up to writeMemoryLimit.
    WaitFor(CancelChunk(blockerSession, /*waitForCancelation=*/ true))
        .ThrowOnError();

    const double batchWeight = static_cast<double>(
        location->GetFairShareWorkloadCategoryWeight(
            EWorkloadCategory::UserBatch));

    const double realtimeWeight = static_cast<double>(
        location->GetFairShareWorkloadCategoryWeight(
            EWorkloadCategory::UserRealtime));

    ASSERT_GT(batchWeight, 0.0);
    ASSERT_GT(realtimeWeight, 0.0);


    i64 batchWindowSize = GetWindowCounters(EWorkloadCategory::UserBatch).SlotWindowSize;
    i64 realtimeWindowSize = GetWindowCounters(EWorkloadCategory::UserRealtime).SlotWindowSize;

    EXPECT_GT(batchWindowSize, 0);
    EXPECT_GT(realtimeWindowSize, 0);
    const double expectedRatio = batchWeight / realtimeWeight;
    const double actualRatio = static_cast<double>(batchWindowSize) / static_cast<double>(realtimeWindowSize);

    EXPECT_NEAR(actualRatio, expectedRatio, 0.01)
        << "Fair-share ratio was not observed"
        << "; batchWindowSize=" << batchWindowSize
        << "; realtimeWindowSize=" << realtimeWindowSize
        << "; actualRatio=" << actualRatio
        << "; expectedRatio=" << expectedRatio;

    WaitFor(CancelChunk(batchSession)).ThrowOnError();
    WaitFor(CancelChunk(realtimeSession)).ThrowOnError();
}

TEST_F(TZeroWeightProbePutBlocksPriorityTest, ZeroWeightConsumesRemainingBandwidth)
{
    const auto& locations = GetDataNodeBootstrap()->GetChunkStore()->Locations();
    ASSERT_EQ(locations.size(), 1u);
    const auto& location = locations.front();

    const i64 writeMemoryLimit = location->GetWriteMemoryLimit();
    ASSERT_GT(writeMemoryLimit, 0);

    auto blockerSession = StartProbingSession(EWorkloadCategory::SystemMerge);
    ProbeAndExpectApproval(blockerSession, writeMemoryLimit);

    constexpr int ProbeRequestCount = 512;
    ASSERT_GE(writeMemoryLimit, ProbeRequestCount);
    const auto blockSize = writeMemoryLimit / ProbeRequestCount;

    auto weightedSession = SubmitProbeRequests(
        blockSize,
        ProbeRequestCount,
        EWorkloadCategory::UserBatch,
        /*ioConsumed*/ 0,
        /*ioFairShareWeight*/ 1.0);
    auto unweightedSession = SubmitProbeRequests(
        blockSize,
        ProbeRequestCount,
        EWorkloadCategory::UserBatch);

    WaitFor(CancelChunk(blockerSession, /*waitForCancelation*/ true))
        .ThrowOnError();

    auto weightedCounters = GetWindowCounters({
        ToString(EWorkloadCategory::UserBatch),
        "weighted",
    });
    auto unweightedCounters = GetWindowCounters({
        ToString(EWorkloadCategory::UserBatch),
        "unweighted",
    });
    EXPECT_EQ(writeMemoryLimit, weightedCounters.SlotWindowSize + unweightedCounters.SlotWindowSize);
    EXPECT_GT(weightedCounters.SlotWindowSize, unweightedCounters.SlotWindowSize);
    EXPECT_LE(unweightedCounters.SlotWindowSize, blockSize);

    WaitFor(CancelChunk(weightedSession, /*waitForCancelation*/ true))
        .ThrowOnError();

    unweightedCounters = GetWindowCounters({
        ToString(EWorkloadCategory::UserBatch),
        "unweighted",
    });
    EXPECT_EQ(writeMemoryLimit, unweightedCounters.SlotWindowSize);

    WaitFor(CancelChunk(unweightedSession)).ThrowOnError();
}

TEST_F(TProbePutBlocksFairShareTest, ProbeDoesNotChangeIOEngineRequestAccounting)
{
    constexpr auto RegularCategory = EWorkloadCategory::SystemReplication;
    constexpr auto ProbeCategory = EWorkloadCategory::UserBatch;
    constexpr int BlockCount = 4;
    constexpr int BlockSize = 1_MB;

    TRandomGenerator generator(42);
    auto blocks = CreateBlocks(BlockCount, BlockSize, generator);
    auto cumulativeBlockSize = CalculateCummulativeBlockSize(blocks);
    TSessionId regularSessionId(MakeRandomId(EObjectType::Chunk, TCellTag(0xf003)), GenericMediumIndex);
    WaitFor(StartChunk(regularSessionId, /*useProbePutBlocks*/ false, /*preallocateDiskSpace*/ false, /*useDirectIo*/ false, TWorkloadDescriptor(RegularCategory))).ThrowOnError();
    WaitFor(PutBlocks(regularSessionId, blocks, 0, cumulativeBlockSize))
        .ThrowOnError();
    WaitFor(FlushBlocks(regularSessionId, BlockCount - 1))
        .ThrowOnError();
    auto regularCounters = GetWindowCounters(RegularCategory);
    TSessionId probeSessionId(MakeRandomId(EObjectType::Chunk, TCellTag(0xf003)), GenericMediumIndex);
    WaitFor(StartChunk(probeSessionId, /*useProbePutBlocks*/ true, /*preallocateDiskSpace*/ false, /*useDirectIo*/ false, TWorkloadDescriptor(ProbeCategory)))
        .ThrowOnError();
    ProbeAndExpectApproval(probeSessionId, cumulativeBlockSize);
    WaitFor(PutBlocks(probeSessionId, blocks, 0, cumulativeBlockSize))
        .ThrowOnError();
    WaitFor(FlushBlocks(probeSessionId, BlockCount - 1))
        .ThrowOnError();
    auto probeCounters = GetWindowCounters(ProbeCategory);

    EXPECT_EQ(cumulativeBlockSize, regularCounters.SlotWindowSize);
    EXPECT_EQ(cumulativeBlockSize, probeCounters.SlotWindowSize);
    EXPECT_EQ(regularCounters.SlotWindowLogCount, probeCounters.SlotWindowLogCount);
    EXPECT_EQ(regularCounters.RequestWindowSize, probeCounters.RequestWindowSize);
    EXPECT_EQ(regularCounters.RequestWindowLogCount, probeCounters.RequestWindowLogCount);
    EXPECT_GT(probeCounters.RequestWindowSize, 0);

    WaitFor(FinishChunk(regularSessionId, BlockCount))
        .ThrowOnError();
    WaitFor(FinishChunk(probeSessionId, BlockCount))
        .ThrowOnError();
}

TEST_F(TProbePutBlocksFairShareTest, FinishChunkReleasesProbeResources)
{
    const auto& locations = GetDataNodeBootstrap()->GetChunkStore()->Locations();
    ASSERT_EQ(locations.size(), 1u);
    const auto& location = locations.front();

    ASSERT_EQ(0, location->GetUsedMemory(EIODirection::Write));

    const auto sessionId = StartProbingSession(EWorkloadCategory::UserBatch);
    ProbeAndExpectApproval(sessionId, location->GetWriteMemoryLimit());

    ASSERT_EQ(location->GetWriteMemoryLimit(), location->GetUsedMemory(EIODirection::Write));

    WaitFor(FinishChunk(sessionId, /*blockCount*/ 0))
        .ThrowOnError();

    EXPECT_EQ(0, location->GetUsedMemory(EIODirection::Write));
}

TEST_P(TSkipWriteThrottlingLocationsTest, SkipThrottlingLocationsOnStartChunk)
{
    const auto& ioWeights = GetParam().IOWeights;
    auto alwaysThrottleLocation = GetParam().AlwaysThrottleLocation;
    auto enableSkipWriteThrottlingLocations = GetParam().SkipWriteThrottlingLocations;
    const auto& locations = GetDataNodeBootstrap()->GetChunkStore()->Locations();

    YT_VERIFY(std::ssize(ioWeights) == std::ssize(locations));

    TSessionId sessionId(MakeRandomId(EObjectType::Chunk, TCellTag(0xf003)), GenericMediumIndex);
    auto rspOrError = WaitFor(StartChunk(sessionId, true, false, false));

    if (alwaysThrottleLocation && enableSkipWriteThrottlingLocations) {
        EXPECT_FALSE(rspOrError.IsOK());
    } else {
        EXPECT_TRUE(rspOrError.IsOK());
    }
}

INSTANTIATE_TEST_SUITE_P(
    TSkipWriteThrottlingLocationsTest,
    TSkipWriteThrottlingLocationsTest,
    ::testing::Values(
        TSkipWriteThrottlingLocationsTestCase{
            .IOWeights = {1, 1, 1, 1, 1},
            .SessionCountLimits = {128, 128, 128, 128, 128},
            .SkipWriteThrottlingLocations = true,
            .AlwaysThrottleLocation = true,
        },
        TSkipWriteThrottlingLocationsTestCase{
            .IOWeights = {1, 1, 1, 1, 1},
            .SessionCountLimits = {128, 128, 128, 128, 128},
            .SkipWriteThrottlingLocations = false,
            .AlwaysThrottleLocation = true,
        },
        TSkipWriteThrottlingLocationsTestCase{
            .IOWeights = {1, 1, 1, 1, 1},
            .SessionCountLimits = {128, 128, 128, 128, 128},
            .SkipWriteThrottlingLocations = true,
            .AlwaysThrottleLocation = false,
        },
        TSkipWriteThrottlingLocationsTestCase{
            .IOWeights = {1, 1, 1, 1, 1},
            .SessionCountLimits = {128, 128, 128, 128, 128},
            .SkipWriteThrottlingLocations = false,
            .AlwaysThrottleLocation = false
        }
    )
);

////////////////////////////////////////////////////////////////////////////////

struct TWriteThrottlingWritableCheckTestCase
{
    std::vector<double> IOWeights = {1., 1.};
    std::vector<int> SessionCountLimits = {128, 128};
    bool AlwaysThrottleLocation = false;
    bool EnableWriteThrottlingWritableCheck = false;
};

////////////////////////////////////////////////////////////////////////////////

class TWriteThrottlingWritableCheckTest
    : public TDataNodeTest
    , public ::testing::WithParamInterface<TWriteThrottlingWritableCheckTestCase>
{
public:
    TWriteThrottlingWritableCheckTest()
        : TDataNodeTest(
            TDataNodeTest::TDataNodeTestParams {
                .ReadThreadCount = 4,
                .WriteThreadCount = 4,
                .ChooseLocationBasedOnIOWeight = true,
                .IOWeights = GetParam().IOWeights,
                .SessionCountLimits = GetParam().SessionCountLimits,
                .AlwaysThrottleLocation = GetParam().AlwaysThrottleLocation,
                .EnableWriteThrottlingWritableCheck = GetParam().EnableWriteThrottlingWritableCheck,
            })
    { }
};

////////////////////////////////////////////////////////////////////////////////

TEST_P(TWriteThrottlingWritableCheckTest, IOWeightZeroWhenThrottlingCheckEnabled)
{
    const auto& locations = GetDataNodeBootstrap()->GetChunkStore()->Locations();
    auto alwaysThrottle = GetParam().AlwaysThrottleLocation;
    auto enableCheck = GetParam().EnableWriteThrottlingWritableCheck;

    for (const auto& location : locations) {
        double ioWeight = location->GetIOWeight();
        if (alwaysThrottle && enableCheck) {
            EXPECT_EQ(ioWeight, 0.0);
        } else {
            EXPECT_GT(ioWeight, 0.0);
        }
    }
}

INSTANTIATE_TEST_SUITE_P(
    TWriteThrottlingWritableCheckTest,
    TWriteThrottlingWritableCheckTest,
    ::testing::Values(
        TWriteThrottlingWritableCheckTestCase{
            .IOWeights = {1, 1, 1, 1, 1},
            .SessionCountLimits = {128, 128, 128, 128, 128},
            .AlwaysThrottleLocation = true,
            .EnableWriteThrottlingWritableCheck = true,
        },
        TWriteThrottlingWritableCheckTestCase{
            .IOWeights = {1, 1, 1, 1, 1},
            .SessionCountLimits = {128, 128, 128, 128, 128},
            .AlwaysThrottleLocation = true,
            .EnableWriteThrottlingWritableCheck = false,
        },
        TWriteThrottlingWritableCheckTestCase{
            .IOWeights = {1, 1, 1, 1, 1},
            .SessionCountLimits = {128, 128, 128, 128, 128},
            .AlwaysThrottleLocation = false,
            .EnableWriteThrottlingWritableCheck = true,
        },
        TWriteThrottlingWritableCheckTestCase{
            .IOWeights = {1, 1, 1, 1, 1},
            .SessionCountLimits = {128, 128, 128, 128, 128},
            .AlwaysThrottleLocation = false,
            .EnableWriteThrottlingWritableCheck = false,
        }
    )
);

////////////////////////////////////////////////////////////////////////////////

class TMediumAwareBlockCacheTest
    : public TDataNodeTest
{
public:
    TMediumAwareBlockCacheTest()
        : TDataNodeTest(TDataNodeTestParams{
            .BlockCacheCapacity = NodeWideBlockCacheCapacity,
            .PerLocationBlockCacheCapacity = PerLocationBlockCacheCapacity,
            .EnableMediumAwareBlockCache = true,
        })
    { }

private:
    static constexpr i64 PerLocationBlockCacheCapacity = 1_MB;
    static constexpr i64 NodeWideBlockCacheCapacity = 2 * PerLocationBlockCacheCapacity;
};

TEST_F(TMediumAwareBlockCacheTest, ReadUsesNewMediumCacheAfterLocationMediumChanges)
{
    const auto& chunkStore = GetDataNodeBootstrap()->GetChunkStore();
    const auto& location = chunkStore->Locations().front();
    UpdateLocationMedium(location, DefaultStoreMediumIndex);

    TSessionId sessionId(MakeRandomId(EObjectType::Chunk, TCellTag(0xf003)), DefaultStoreMediumIndex);
    auto blocks = FillWithRandomBlocks(
        sessionId,
        /*blockCount*/ 1,
        /*blockSize*/ 4_KB,
        /*useProbePutBlocks*/ false,
        /*preallocateDiskSpace*/ false,
        /*useDirectIo*/ false,
        /*populateCache*/ true);
    TBlockId blockId(sessionId.ChunkId, /*blockIndex*/ 0);

    const auto& manager = GetDataNodeBootstrap()->GetMediumAwareBlockCacheManager();
    auto defaultMediumCache = manager->GetBlockCacheForMedium(DefaultStoreMediumIndex);
    auto ssdMediumCache = manager->GetBlockCacheForMedium(TestSsdMediumIndex);
    ASSERT_NE(defaultMediumCache.Get(), ssdMediumCache.Get());
    EXPECT_TRUE(defaultMediumCache->FindBlock(blockId, EBlockType::CompressedData));
    EXPECT_FALSE(GetDataNodeBootstrap()->GetBlockCache()->FindBlock(
        blockId,
        EBlockType::CompressedData));

    manager->RemoveChunkBlocks(sessionId.ChunkId);

    auto firstResponseOrError = WaitFor(GetBlockSet(
        sessionId.ChunkId,
        /*blockIndices*/ {0},
        /*populateCache*/ true,
        /*fetchFromCache*/ true,
        /*fetchFromDisk*/ true));
    ASSERT_TRUE(firstResponseOrError.IsOK()) << ToString(firstResponseOrError);
    EXPECT_EQ(BlocksToChecksums(GetRpcAttachedBlocks(firstResponseOrError.Value())), BlocksToChecksums(blocks));
    EXPECT_TRUE(defaultMediumCache->FindBlock(blockId, EBlockType::CompressedData));
    EXPECT_FALSE(ssdMediumCache->FindBlock(blockId, EBlockType::CompressedData));

    UpdateLocationMedium(location, TestSsdMediumIndex);
    ASSERT_EQ(location->GetMediumIndex(), TestSsdMediumIndex);

    auto secondResponseOrError = WaitFor(GetBlockSet(
        sessionId.ChunkId,
        /*blockIndices*/ {0},
        /*populateCache*/ true,
        /*fetchFromCache*/ true,
        /*fetchFromDisk*/ true));
    ASSERT_TRUE(secondResponseOrError.IsOK()) << ToString(secondResponseOrError);
    EXPECT_EQ(BlocksToChecksums(GetRpcAttachedBlocks(secondResponseOrError.Value())), BlocksToChecksums(blocks));
    EXPECT_TRUE(ssdMediumCache->FindBlock(blockId, EBlockType::CompressedData));
}

////////////////////////////////////////////////////////////////////////////////

TEST_F(TDataNodeTest, StartChunkReflectsNetInThrottlerQueueSize)
{
    auto bootstrap = GetDataNodeBootstrap();
    bootstrap->GetDynamicConfigManager()->GetConfig()->DataNode->EnableInThrottlerQueueWritableCheck = true;
    bootstrap->GetDynamicConfigManager()->GetConfig()->DataNode->NetInThrottlingLimit = 0;

    TWorkloadDescriptor workloadDescriptor{EWorkloadCategory::SystemReplication};
    auto inThrottler = bootstrap->GetInThrottler(workloadDescriptor);
    auto throttleFuture = inThrottler->Throttle(2_GB);

    EXPECT_GT(inThrottler->GetQueueTotalAmount(), 0);

    TSessionId sessionId(MakeRandomId(EObjectType::Chunk, TCellTag(0xf003)), GenericMediumIndex);
    auto rspOrError = WaitFor(StartChunk(sessionId, false, false, false, workloadDescriptor));
    EXPECT_FALSE(rspOrError.IsOK());

    inThrottler->Release(2_GB);
    Y_UNUSED(throttleFuture);
}

TEST_F(TDataNodeTest, NetInThrottlingIsReportedAsWriteThrottling)
{
    auto bootstrap = GetDataNodeBootstrap();
    bootstrap->GetDynamicConfigManager()->GetConfig()->DataNode->NetInThrottlingLimit = 0;

    TWorkloadDescriptor workloadDescriptor{EWorkloadCategory::SystemReplication};
    auto inThrottler = bootstrap->GetInThrottler(workloadDescriptor);
    auto throttleFuture = inThrottler->Throttle(2_GB);

    EXPECT_GT(inThrottler->GetQueueTotalAmount(), 0);

    const std::string networkName = "test_network";
    auto result = bootstrap->CheckNetInThrottling(networkName, workloadDescriptor);
    EXPECT_TRUE(result.Enabled);

    NNodeTrackerClient::NProto::TClusterNodeStatistics statistics;
    bootstrap->GetNetworkStatistics().UpdateStatistics(&statistics);

    const NNodeTrackerClient::NProto::TNetworkStatistics* networkStatistics = nullptr;
    for (const auto& network : statistics.network()) {
        if (network.network() == networkName) {
            networkStatistics = &network;
            break;
        }
    }

    ASSERT_NE(networkStatistics, nullptr);
    EXPECT_FALSE(networkStatistics->throttling_reads());
    EXPECT_TRUE(networkStatistics->throttling_writes());

    inThrottler->Release(2_GB);
    WaitFor(throttleFuture)
        .ThrowOnError();
}

TEST_F(TDataNodeTest, StartChunkIgnoresNetInThrottlerQueueSizeWhenFlagDisabled)
{
    auto bootstrap = GetDataNodeBootstrap();
    bootstrap->GetDynamicConfigManager()->GetConfig()->DataNode->EnableInThrottlerQueueWritableCheck = false;
    bootstrap->GetDynamicConfigManager()->GetConfig()->DataNode->NetInThrottlingLimit = 0;

    TWorkloadDescriptor workloadDescriptor{EWorkloadCategory::SystemReplication};
    auto inThrottler = bootstrap->GetInThrottler(workloadDescriptor);
    auto throttleFuture = inThrottler->Throttle(2_GB);

    EXPECT_GT(inThrottler->GetQueueTotalAmount(), 0);

    TSessionId sessionId(MakeRandomId(EObjectType::Chunk, TCellTag(0xf003)), GenericMediumIndex);
    auto rspOrError = WaitFor(StartChunk(sessionId, false, false, false, workloadDescriptor));
    EXPECT_TRUE(rspOrError.IsOK());

    inThrottler->Release(2_GB);
    Y_UNUSED(throttleFuture);
}

TEST_F(TDataNodeTest, ProbePutBlocksReflectsNetInThrottlerQueueSize)
{
    auto bootstrap = GetDataNodeBootstrap();
    bootstrap->GetDynamicConfigManager()->GetConfig()->DataNode->UseProbePutBlocks = true;
    bootstrap->GetDynamicConfigManager()->GetConfig()->DataNode->EnableInThrottlerQueueWritableCheck = true;
    bootstrap->GetDynamicConfigManager()->GetConfig()->DataNode->NetInThrottlingLimit = 0;

    TWorkloadDescriptor workloadDescriptor{EWorkloadCategory::SystemReplication};
    TSessionId sessionId(MakeRandomId(EObjectType::Chunk, TCellTag(0xf003)), GenericMediumIndex);
    WaitFor(StartChunk(sessionId, true, false, false, workloadDescriptor))
        .ThrowOnError();

    auto initialResponse = WaitFor(ProbePutBlocks(sessionId, 1_MB))
        .ValueOrThrow();
    EXPECT_EQ(initialResponse->probe_put_blocks_state().approved_cumulative_block_size(), 1_MB);

    auto inThrottler = bootstrap->GetInThrottler(workloadDescriptor);
    auto throttleFuture = inThrottler->Throttle(2_GB);

    EXPECT_GT(inThrottler->GetQueueTotalAmount(), 0);
    auto throttledResponse = WaitFor(ProbePutBlocks(sessionId, 2_MB))
        .ValueOrThrow();
    EXPECT_EQ(throttledResponse->probe_put_blocks_state().requested_cumulative_block_size(), 2_MB);
    EXPECT_EQ(throttledResponse->probe_put_blocks_state().approved_cumulative_block_size(), 0);

    auto throttledPingResponse = WaitFor(PingSession(sessionId))
        .ValueOrThrow();
    EXPECT_EQ(throttledPingResponse->probe_put_blocks_state().requested_cumulative_block_size(), 2_MB);
    EXPECT_EQ(throttledPingResponse->probe_put_blocks_state().approved_cumulative_block_size(), 0);

    auto session = bootstrap->GetSessionManager()->GetSessionOrThrow(sessionId.ChunkId);
    EXPECT_EQ(session->GetApprovedCumulativeBlockSize(), 2_MB);

    inThrottler->Release(2_GB);
    WaitFor(throttleFuture)
        .ThrowOnError();

    auto response = WaitFor(ProbePutBlocks(sessionId, 2_MB))
        .ValueOrThrow();
    EXPECT_EQ(response->probe_put_blocks_state().approved_cumulative_block_size(), 2_MB);
}

TEST_F(TDataNodeTest, ProbePutBlocksIgnoresNetInThrottlerQueueSizeWhenFlagDisabled)
{
    auto bootstrap = GetDataNodeBootstrap();
    bootstrap->GetDynamicConfigManager()->GetConfig()->DataNode->UseProbePutBlocks = true;
    bootstrap->GetDynamicConfigManager()->GetConfig()->DataNode->EnableInThrottlerQueueWritableCheck = false;
    bootstrap->GetDynamicConfigManager()->GetConfig()->DataNode->NetInThrottlingLimit = 0;

    TWorkloadDescriptor workloadDescriptor{EWorkloadCategory::SystemReplication};
    TSessionId sessionId(MakeRandomId(EObjectType::Chunk, TCellTag(0xf003)), GenericMediumIndex);
    WaitFor(StartChunk(sessionId, true, false, false, workloadDescriptor))
        .ThrowOnError();

    auto inThrottler = bootstrap->GetInThrottler(workloadDescriptor);
    auto throttleFuture = inThrottler->Throttle(2_GB);

    EXPECT_GT(inThrottler->GetQueueTotalAmount(), 0);
    auto response = WaitFor(ProbePutBlocks(sessionId, 1_MB))
        .ValueOrThrow();
    EXPECT_EQ(response->probe_put_blocks_state().approved_cumulative_block_size(), 1_MB);

    inThrottler->Release(2_GB);
    Y_UNUSED(throttleFuture);
}

TEST_F(TDataNodeTest, UserWorkloadsShareDefaultNetThrottlersWhenNotConfigured)
{
    auto bootstrap = GetDataNodeBootstrap();

    // |Idle| never has a dedicated bucket, so these are the default throttlers.
    auto defaultInThrottler = bootstrap->GetInThrottler(TWorkloadDescriptor(EWorkloadCategory::Idle));
    auto defaultOutThrottler = bootstrap->GetOutThrottler(TWorkloadDescriptor(EWorkloadCategory::Idle));

    for (auto category : {
        EWorkloadCategory::UserBatch,
        EWorkloadCategory::UserInteractive,
        EWorkloadCategory::UserRealtime,
        EWorkloadCategory::UserDynamicStoreRead,
    }) {
        EXPECT_EQ(bootstrap->GetInThrottler(TWorkloadDescriptor(category)), defaultInThrottler);
        EXPECT_EQ(bootstrap->GetOutThrottler(TWorkloadDescriptor(category)), defaultOutThrottler);
    }

    EXPECT_EQ(
        bootstrap->GetInThrottler(TWorkloadDescriptor(EWorkloadCategory::SystemReplication)),
        bootstrap->GetThrottler(EDataNodeThrottlerKind::ReplicationIn));
    EXPECT_EQ(
        bootstrap->GetOutThrottler(TWorkloadDescriptor(EWorkloadCategory::SystemRepair)),
        bootstrap->GetThrottler(EDataNodeThrottlerKind::RepairOut));
}

class TConfiguredUserWorkloadThrottlersTest
    : public TDataNodeTest
{
public:
    TConfiguredUserWorkloadThrottlersTest()
        : TDataNodeTest(TDataNodeTestParams{
            .InThrottlers = {
                {"user_batch_in", New<TFairThrottlerBucketConfig>()},
                {"user_interactive_in", New<TFairThrottlerBucketConfig>()},
            },
            .OutThrottlers = {
                {"user_realtime_out", New<TFairThrottlerBucketConfig>()},
            },
        })
    { }
};

TEST_F(TConfiguredUserWorkloadThrottlersTest, ConfiguredUserWorkloadsGetDedicatedNetThrottlers)
{
    auto bootstrap = GetDataNodeBootstrap();

    // |Idle| never has a dedicated bucket, so these are the default throttlers.
    auto defaultInThrottler = bootstrap->GetInThrottler(TWorkloadDescriptor(EWorkloadCategory::Idle));
    auto defaultOutThrottler = bootstrap->GetOutThrottler(TWorkloadDescriptor(EWorkloadCategory::Idle));

    auto batchInThrottler = bootstrap->GetInThrottler(TWorkloadDescriptor(EWorkloadCategory::UserBatch));
    EXPECT_EQ(batchInThrottler, bootstrap->GetThrottler(EDataNodeThrottlerKind::UserBatchIn));
    EXPECT_TRUE(batchInThrottler);
    EXPECT_NE(batchInThrottler, defaultInThrottler);

    auto interactiveInThrottler = bootstrap->GetInThrottler(TWorkloadDescriptor(EWorkloadCategory::UserInteractive));
    EXPECT_EQ(interactiveInThrottler, bootstrap->GetThrottler(EDataNodeThrottlerKind::UserInteractiveIn));
    EXPECT_TRUE(interactiveInThrottler);
    EXPECT_NE(interactiveInThrottler, defaultInThrottler);

    auto realtimeOutThrottler = bootstrap->GetOutThrottler(TWorkloadDescriptor(EWorkloadCategory::UserRealtime));
    EXPECT_EQ(realtimeOutThrottler, bootstrap->GetThrottler(EDataNodeThrottlerKind::UserRealtimeOut));
    EXPECT_TRUE(realtimeOutThrottler);
    EXPECT_NE(realtimeOutThrottler, defaultOutThrottler);

    EXPECT_EQ(bootstrap->GetInThrottler(TWorkloadDescriptor(EWorkloadCategory::UserRealtime)), defaultInThrottler);
    EXPECT_EQ(bootstrap->GetOutThrottler(TWorkloadDescriptor(EWorkloadCategory::UserBatch)), defaultOutThrottler);
    EXPECT_EQ(bootstrap->GetInThrottler(TWorkloadDescriptor(EWorkloadCategory::UserDynamicStoreRead)), defaultInThrottler);
}

////////////////////////////////////////////////////////////////////////////////

TEST_P(TIOWeightTest, IoBasedOnIoWeight)
{
    auto& ioWeights = GetParam().IOWeights;
    auto& locations = GetDataNodeBootstrap()->GetChunkStore()->Locations();

    YT_VERIFY(std::ssize(ioWeights) == std::ssize(locations));

    std::vector<TFuture<void>> futures;
    futures.resize(256);

    for (auto& future : futures) {
        TSessionId sessionId(MakeRandomId(EObjectType::Chunk, TCellTag(0xf003)), GenericMediumIndex);
        future = BIND(&TDataNodeTest::FillWithRandomBlocks, this, sessionId, 1, 1_KB, false, false, false, false)
            .AsyncVia(GetActionQueue()->GetInvoker())
            .Run()
            .AsVoid();
    }

    for (const auto& future : futures) {
        future.BlockingWait();
    }

    std::vector<double> usedSpaces;
    usedSpaces.reserve(std::ssize(locations));

    for (const auto& location : locations) {
        usedSpaces.push_back(location->GetUsedSpace());
    }

    auto sortedUsedSpaces = usedSpaces;

    std::sort(sortedUsedSpaces.begin(), sortedUsedSpaces.end());

    EXPECT_EQ(sortedUsedSpaces, usedSpaces);
}

INSTANTIATE_TEST_SUITE_P(
    TIOWeightTest,
    TIOWeightTest,
    ::testing::Values(
        TIOWeightTestCase{
            .IOWeights = {0.0001, 0.001, 0.01, 0.1, 1.},
            .SessionCountLimits = {1024, 1024, 1024, 1024, 1024},
        },
        TIOWeightTestCase{
            .IOWeights = {0.2, 0.5},
            .SessionCountLimits = {256, 256},
        },
        TIOWeightTestCase{
            .IOWeights = {0.2, 0.6, 1.5},
            .SessionCountLimits = {128, 128, 128},
        },
        TIOWeightTestCase{
            .IOWeights = {1., 1.},
            .SessionCountLimits = {16, 256},
        }
    )
);

TEST_P(TGetBlockSetGapTest, GetBlocksByOneDiskIORequestTest)
{
    auto testCase = GetParam();

    TSessionId sessionId(MakeRandomId(EObjectType::Chunk, TCellTag(0xf003)), GenericMediumIndex);
    int blockCount = testCase.BlockCount;
    int blockSize = testCase.BlockSize;
    auto blocks = FillWithRandomBlocks(sessionId, blockCount, blockSize);

    std::vector<int> blockIndices(blockCount);
    if (testCase.CoalescedReadMaxGapSize >= blockSize) {
        blockIndices.resize(blockCount / 2);
        for (int i = 0; i < std::ssize(blockIndices); i++) {
            blockIndices[i] = i * 2;
        }
    } else {
        for (int i = 0; i < std::ssize(blockIndices); i++) {
            blockIndices[i] = i;
        }
    }
    std::vector<TBlock> fetchedBlocks(blockIndices.size());
    std::transform(blockIndices.begin(), blockIndices.end(), fetchedBlocks.begin(), [&] (int blockIndex) {
        return blocks[blockIndex];
    });
    auto rspOrError = WaitFor(GetBlockSet(sessionId.ChunkId, blockIndices, testCase.PopulateCache, testCase.FetchFromCache, testCase.FetchFromDisk));
    YT_VERIFY(rspOrError.IsOK());
    auto rsp = rspOrError.Value();
    auto chunkReaderStatistics = rsp->chunk_reader_statistics();
    EXPECT_EQ(chunkReaderStatistics.data_io_requests(), 1);
    auto gotBlocks = GetRpcAttachedBlocks(rsp);
    EXPECT_EQ(gotBlocks.size(), fetchedBlocks.size());
    EXPECT_EQ(BlocksToChecksums(gotBlocks), BlocksToChecksums(fetchedBlocks));
}

INSTANTIATE_TEST_SUITE_P(
    TGetBlockSetGapTest,
    TGetBlockSetGapTest,
    ::testing::Values(
        TGetBlockSetGapTestCase{
            .PopulateCache = false,
            .FetchFromCache = false,
            .FetchFromDisk = true,
            .EnableSequentialIORequests = true,
        },
        TGetBlockSetGapTestCase{
            .PopulateCache = false,
            .FetchFromCache = false,
            .FetchFromDisk = true,
            .EnableSequentialIORequests = false,
        },
        TGetBlockSetGapTestCase{
            .BlockSize = 1_KB,
            .PopulateCache = false,
            .FetchFromCache = false,
            .FetchFromDisk = true,
            .EnableSequentialIORequests = false,
            .CoalescedReadMaxGapSize = 1_KB,
        },
        TGetBlockSetGapTestCase{
            .BlockSize = 1_KB,
            .PopulateCache = false,
            .FetchFromCache = false,
            .FetchFromDisk = true,
            .EnableSequentialIORequests = false,
            .CoalescedReadMaxGapSize = 1_KB / 2,
        }
    )
);

TEST_F(TGetBlockSetBatchTest, LimitsInFlightReadsByRequestCount)
{
    auto rsp = ReadBlocksWithLimits(
        /*maxInFlightReadRequestCount*/ 1,
        /*maxInFlightReadDataSize*/ std::numeric_limits<i64>::max(),
        TDuration::MilliSeconds(2500));

    EXPECT_EQ(rsp->chunk_reader_statistics().data_io_requests(), 1);
    EXPECT_EQ(rsp->chunk_reader_statistics().data_bytes_read_from_disk(), 1_KB);
    auto blocks = GetRpcAttachedBlocks(rsp);
    ASSERT_EQ(blocks.size(), 4u);
    EXPECT_TRUE(blocks[0]);
    EXPECT_FALSE(blocks[1]);
    EXPECT_FALSE(blocks[2]);
    EXPECT_FALSE(blocks[3]);
}

TEST_F(TGetBlockSetBatchTest, LimitsInFlightReadsByDataSize)
{
    auto rsp = ReadBlocksWithLimits(
        /*maxInFlightReadRequestCount*/ std::numeric_limits<int>::max(),
        /*maxInFlightReadDataSize*/ 1_KB,
        TDuration::MilliSeconds(2500));

    EXPECT_EQ(rsp->chunk_reader_statistics().data_io_requests(), 1);
    EXPECT_EQ(rsp->chunk_reader_statistics().data_bytes_read_from_disk(), 1_KB);
    auto blocks = GetRpcAttachedBlocks(rsp);
    ASSERT_EQ(blocks.size(), 4u);
    EXPECT_TRUE(blocks[0]);
    EXPECT_FALSE(blocks[1]);
    EXPECT_FALSE(blocks[2]);
    EXPECT_FALSE(blocks[3]);
}

TEST_F(TGetBlockSetBatchTest, RefillsSlidingWindow)
{
    auto rsp = ReadBlocksWithLimits(
        /*maxInFlightReadRequestCount*/ 2,
        /*maxInFlightReadDataSize*/ std::numeric_limits<i64>::max(),
        TDuration::MilliSeconds(500));

    EXPECT_EQ(rsp->chunk_reader_statistics().data_io_requests(), 4);
    EXPECT_EQ(rsp->chunk_reader_statistics().data_bytes_read_from_disk(), 4_KB);
    auto blocks = GetRpcAttachedBlocks(rsp);
    ASSERT_EQ(blocks.size(), 4u);
    EXPECT_TRUE(blocks[0]);
    EXPECT_TRUE(blocks[1]);
    EXPECT_TRUE(blocks[2]);
    EXPECT_TRUE(blocks[3]);
}

TEST_F(TGetBlockSetBatchTest, UsesStricterLimit)
{
    auto rsp = ReadBlocksWithLimits(
        /*maxInFlightReadRequestCount*/ 1,
        /*maxInFlightReadDataSize*/ 2_KB,
        TDuration::MilliSeconds(2500));

    EXPECT_EQ(rsp->chunk_reader_statistics().data_io_requests(), 1);
    EXPECT_EQ(rsp->chunk_reader_statistics().data_bytes_read_from_disk(), 1_KB);
    auto blocks = GetRpcAttachedBlocks(rsp);
    ASSERT_EQ(blocks.size(), 4u);
    EXPECT_TRUE(blocks[0]);
    EXPECT_FALSE(blocks[1]);
    EXPECT_FALSE(blocks[2]);
    EXPECT_FALSE(blocks[3]);
}

TEST_F(TGetBlockSetBatchTest, StartsSingleOversizedRequest)
{
    auto rsp = ReadBlocksWithLimits(
        /*maxInFlightReadRequestCount*/ 1,
        /*maxInFlightReadDataSize*/ 1_KB,
        TDuration::Zero(),
        /*blockCount*/ 2,
        /*blockSize*/ 2_KB);

    EXPECT_EQ(rsp->chunk_reader_statistics().data_io_requests(), 1);
    EXPECT_EQ(rsp->chunk_reader_statistics().data_bytes_read_from_disk(), 2_KB);
    auto blocks = GetRpcAttachedBlocks(rsp);
    ASSERT_EQ(blocks.size(), 1u);
    EXPECT_TRUE(blocks[0]);
}

TEST_F(TGetBlockSetBatchTest, HandlesConcurrentCompletions)
{
    constexpr int BlockCount = 32;

    auto rsp = ReadBlocksWithLimits(
        /*maxInFlightReadRequestCount*/ 8,
        /*maxInFlightReadDataSize*/ std::numeric_limits<i64>::max(),
        TDuration::Zero(),
        BlockCount);

    EXPECT_EQ(rsp->chunk_reader_statistics().data_io_requests(), BlockCount / 2);
    EXPECT_EQ(rsp->chunk_reader_statistics().data_bytes_read_from_disk(), BlockCount / 2 * 1_KB);
    auto blocks = GetRpcAttachedBlocks(rsp);
    ASSERT_EQ(std::ssize(blocks), BlockCount / 2);
    for (const auto& block : blocks) {
        EXPECT_TRUE(block);
    }
}

TEST_P(TGetBlockSetTest, GetBlockSetTest)
{
    auto testCase = GetParam();

    TSessionId sessionId(MakeRandomId(EObjectType::Chunk, TCellTag(0xf003)), GenericMediumIndex);
    TRandomGenerator generator(42);
    int blockCount = testCase.BlockCount;
    int blkSize = testCase.BlockSize;
    auto blocks = FillWithRandomBlocks(sessionId, blockCount, blkSize, testCase.UseProbePutBlocks, testCase.PreallocateDiskSpace);

    int getBlockSetCount = testCase.ParallelGetBlockSetCount;
    std::vector<TFuture<void>> getBlockSetFutures;
    getBlockSetFutures.reserve(getBlockSetCount);
    for (int i = 0; i < getBlockSetCount; ++i) {
        auto blockIndices = GenerateRandomBlockIdsWithOrder(0, blocks.size() - 1, testCase.BlocksInRequest, generator);
        std::vector<TBlock> fetchedBlocks(blockIndices.size());
        for (int j = 0; j < std::ssize(blockIndices); ++j) {
            fetchedBlocks[j] = blocks[blockIndices[j]];
        }
        auto future = BIND([this, &testCase, sessionId, blockIndices, fetchedBlocks = std::move(fetchedBlocks)] {
                while (true) {
                    auto rsp = WaitFor(GetBlockSet(
                        sessionId.ChunkId,
                        blockIndices,
                        testCase.PopulateCache,
                        testCase.FetchFromCache,
                        testCase.FetchFromDisk))
                        .ValueOrThrow();
                    if (rsp->disk_throttling() || rsp->net_throttling()) {
                        TDelayedExecutor::WaitForDuration(TDuration::MilliSeconds(10));
                        continue;
                    }
                    auto gotBlocks = GetRpcAttachedBlocks(rsp);
                    EXPECT_EQ(gotBlocks.size(), fetchedBlocks.size());
                    EXPECT_EQ(BlocksToChecksums(gotBlocks), BlocksToChecksums(fetchedBlocks));
                    return;
                }
            })
            .AsyncVia(GetActionQueue()->GetInvoker())
            .Run();
        getBlockSetFutures.push_back(std::move(future));
    }

    auto allsucceededGetBlockSetFutures = AllSucceeded(getBlockSetFutures);
    EXPECT_TRUE(allsucceededGetBlockSetFutures.BlockingWait(TDuration::Seconds(120)));
    auto getBlockSetFuturesResult = allsucceededGetBlockSetFutures.TryGet();
    EXPECT_TRUE(getBlockSetFuturesResult.has_value());
    EXPECT_TRUE(getBlockSetFuturesResult.has_value() && getBlockSetFuturesResult->IsOK());

    const auto& hugePageManager = GetDataNodeBootstrap()->GetHugePageManager();
    bool expectHugePagesUsed =
        testCase.EnableHugePageManager &&
        testCase.UseDirectIOForReads;

    if (expectHugePagesUsed) {
        YT_VERIFY(hugePageManager->GetHugePageSize() > 0);
        EXPECT_GT(hugePageManager->GetUsedHugePageCount(), 0);
    } else {
        EXPECT_EQ(hugePageManager->GetUsedHugePageCount(), 0);
    }
}

INSTANTIATE_TEST_SUITE_P(
    TGetBlockSetTest,
    TGetBlockSetTest,
    ::testing::ValuesIn(GenerateGetBlockSetParams())
);

class TOversizedBlockCacheTest
    : public TDataNodeTest
{
public:
    TOversizedBlockCacheTest()
        : TDataNodeTest(
            TDataNodeTest::TDataNodeTestParams {
                .BlockCacheCapacity = 1_KB,
                .RejectOversizedBlockCacheItems = true,
            })
    { }
};

TEST_F(TOversizedBlockCacheTest, DoesNotChargeBlockCacheMemory)
{
    TSessionId sessionId(MakeRandomId(EObjectType::Chunk, TCellTag(0xf003)), GenericMediumIndex);
    auto blocks = FillWithRandomBlocks(sessionId, /*blockCount*/ 1, /*blockSize*/ 4_KB);

    auto rspOrError = WaitFor(GetBlockSet(
        sessionId.ChunkId,
        /*blockIndices*/ std::vector<int>{0},
        /*populateCache*/ true,
        /*fetchFromCache*/ true,
        /*fetchFromDisk*/ true));
    ASSERT_TRUE(rspOrError.IsOK());

    auto gotBlocks = GetRpcAttachedBlocks(rspOrError.Value());
    ASSERT_EQ(gotBlocks.size(), 1u);
    EXPECT_EQ(BlocksToChecksums(gotBlocks), BlocksToChecksums(blocks));

    auto cacheCookie = GetDataNodeBootstrap()->GetBlockCache()->GetBlockCookie(
        TBlockId(MakeRandomId(EObjectType::Chunk, TCellTag(0xf003)), 0),
        EBlockType::CompressedData);
    ASSERT_TRUE(cacheCookie->IsActive());
    cacheCookie->SetBlock(blocks[0]);

    EXPECT_EQ(GetDataNodeBootstrap()->GetNodeMemoryUsageTracker()->GetUsed(EMemoryCategory::BlockCache), 0);
}

class TConsumerCookieFailSessionTest
    : public TDataNodeTest
{
public:
    TConsumerCookieFailSessionTest()
        : TDataNodeTest(
            TDataNodeTest::TDataNodeTestParams {
                .BlockCacheCapacity = 16_KB,
            })
    { }
};

TEST_F(TConsumerCookieFailSessionTest, FailedReadSessionDoesNotSetConsumerCookie)
{
    constexpr int ExistingBlockIndex = 0;
    constexpr int MissingBlockIndex = 1;

    TSessionId sessionId(MakeRandomId(EObjectType::Chunk, TCellTag(0xf003)), GenericMediumIndex);
    auto blocks = FillWithRandomBlocks(sessionId, /*blockCount*/ 1, /*blockSize*/ 4_KB);
    auto blockId = TBlockId(sessionId.ChunkId, ExistingBlockIndex);

    // Keep the block pending outside the read session. The session must fail on the missing block
    // without waiting for this block to become available.
    std::unique_ptr<ICachedBlockCookie> producerCookie =
        GetDataNodeBootstrap()->GetBlockCache()->GetBlockCookie(
            blockId,
            EBlockType::CompressedData);
    ASSERT_TRUE(producerCookie->IsActive());

    auto failedRspOrError = WaitFor(GetBlockSet(
        sessionId.ChunkId,
        /*blockIndices*/ std::vector<int>{ExistingBlockIndex, MissingBlockIndex},
        /*populateCache*/ true,
        /*fetchFromCache*/ true,
        /*fetchFromDisk*/ true,
        /*workloadDescriptor*/ {},
        /*requestTimeout*/ TDuration::Seconds(1)));
    ASSERT_FALSE(failedRspOrError.IsOK());

    producerCookie->SetBlock(blocks[0]);
}

class TReadBlocksDeadlineTest
    : public TDataNodeTest
    , public ::testing::WithParamInterface<std::tuple</*failSession*/ bool, /*returnBlocks*/ bool>>
{
public:
    TReadBlocksDeadlineTest()
        : TDataNodeTest(
            TDataNodeTest::TDataNodeTestParams {
                .CoalescedReadMaxGapSize = 0,
            })
    { }
};

TEST_P(TReadBlocksDeadlineTest, GetBlockSet)
{
    const auto [failSessionAtDeadline, returnBlocksIfSessionFails] = GetParam();

    TSessionId sessionId(MakeRandomId(EObjectType::Chunk, TCellTag(0xf003)), GenericMediumIndex);
    auto blocks = FillWithRandomBlocks(sessionId, /*blockCount*/ 16, /*blockSize*/ 4_KB);

    auto dyn = GetDataNodeBootstrap()->GetDynamicConfigManager()->GetConfig()->DataNode;
    dyn->FailSessionAtReadBlocksDeadline = failSessionAtDeadline;
    dyn->ReturnBlocksIfSessionFails = returnBlocksIfSessionFails;

    // Make the server-side read routine hit its internal deadline quickly,
    // while the RPC itself has enough time to complete.
    dyn->TestingOptions->BlockReadTimeoutFraction = 0.75;
    dyn->TestingOptions->DelayBeforeBlobChunkRead = TDuration::Seconds(2);

    auto rspOrError = WaitFor(GetBlockSet(
        sessionId.ChunkId,
        /*blockIndices*/ std::vector<int>{0, 2, 4, 6},
        /*populateCache*/ false,
        /*fetchFromCache*/ false,
        /*fetchFromDisk*/ true,
        /*workloadDescriptor*/ {},
        /*requestTimeout*/ TDuration::Seconds(4)));

    if (!failSessionAtDeadline) {
        EXPECT_TRUE(rspOrError.IsOK());
        auto gotBlocks = GetRpcAttachedBlocks(rspOrError.Value());
        for (const auto& block : gotBlocks) {
            EXPECT_TRUE(block.Size() == 0);
        }
        return;
    }

    if (!returnBlocksIfSessionFails) {
        EXPECT_FALSE(rspOrError.IsOK());
        return;
    }

    EXPECT_TRUE(rspOrError.IsOK());
    auto gotBlocks = GetRpcAttachedBlocks(rspOrError.Value());
    int notEmptyBlocks = 0;
    for (const auto& block : gotBlocks) {
        if (block) {
            ++notEmptyBlocks;
        }
    }
    EXPECT_GT(notEmptyBlocks, 0);
    EXPECT_LT(notEmptyBlocks, 4);
}

INSTANTIATE_TEST_SUITE_P(
    TReadBlocksDeadlineTest,
    TReadBlocksDeadlineTest,
    ::testing::Values(
        std::tuple(false, false),
        std::tuple(false, true),
        std::tuple(true, false),
        std::tuple(true, true))
);

class TReadBlocksDeadlineCancellationTest
    : public TDataNodeTest
{
public:
    static constexpr i64 BlockCacheCapacity = 16_KB;

    TReadBlocksDeadlineCancellationTest()
        : TDataNodeTest(
            TDataNodeTest::TDataNodeTestParams {
                .CoalescedReadMaxGapSize = 0,
                .BlockCacheCapacity = BlockCacheCapacity,
            })
    { }
};

TEST_F(TReadBlocksDeadlineCancellationTest, SessionDeadlineCancelledOnFastComplete)
{
    TSessionId sessionId(MakeRandomId(EObjectType::Chunk, TCellTag(0xf003)), GenericMediumIndex);
    auto blocks = FillWithRandomBlocks(sessionId, /*blockCount*/ 64, /*blockSize*/ 4_KB);

    auto dyn = GetDataNodeBootstrap()->GetDynamicConfigManager()->GetConfig()->DataNode;
    dyn->FailSessionAtReadBlocksDeadline = true;
    dyn->ReturnBlocksIfSessionFails = false;
    dyn->TestingOptions->BlockReadTimeoutFraction = 0.75;
    dyn->TestingOptions->DelayBeforeBlobChunkRead.reset();

    for (int blockIndex = 0; blockIndex < std::ssize(blocks); ++blockIndex) {
        auto rspOrError = WaitFor(GetBlockSet(
            sessionId.ChunkId,
            /*blockIndices*/ std::vector{blockIndex},
            /*populateCache*/ true,
            /*fetchFromCache*/ false,
            /*fetchFromDisk*/ true,
            /*workloadDescriptor*/ {},
            /*requestTimeout*/ TDuration::Seconds(30)));

        ASSERT_TRUE(rspOrError.IsOK());
        auto gotBlocks = GetRpcAttachedBlocks(rspOrError.Value());
        ASSERT_EQ(gotBlocks.size(), 1u);
        EXPECT_EQ(gotBlocks[0].GetOrComputeChecksum(), blocks[blockIndex].GetOrComputeChecksum());
    }

    TDelayedExecutor::WaitForDuration(TDuration::MilliSeconds(100));

    auto blockCacheMemoryUsed = GetDataNodeBootstrap()->GetNodeMemoryUsageTracker()->GetUsed(
        EMemoryCategory::BlockCache);
    EXPECT_LE(blockCacheMemoryUsed, BlockCacheCapacity);
}

TEST_F(TReadBlocksDeadlineCancellationTest, SessionDeadlineStillFailsOnSlowRead)
{
    TSessionId sessionId(MakeRandomId(EObjectType::Chunk, TCellTag(0xf003)), GenericMediumIndex);
    FillWithRandomBlocks(sessionId, /*blockCount*/ 16, /*blockSize*/ 4_KB);

    auto dyn = GetDataNodeBootstrap()->GetDynamicConfigManager()->GetConfig()->DataNode;
    dyn->FailSessionAtReadBlocksDeadline = true;
    dyn->ReturnBlocksIfSessionFails = false;
    dyn->TestingOptions->BlockReadTimeoutFraction = 0.75;
    dyn->TestingOptions->DelayBeforeBlobChunkRead = TDuration::Seconds(2);

    auto rspOrError = WaitFor(GetBlockSet(
        sessionId.ChunkId,
        /*blockIndices*/ std::vector<int>{0, 2, 4, 6},
        /*populateCache*/ true,
        /*fetchFromCache*/ false,
        /*fetchFromDisk*/ true,
        /*workloadDescriptor*/ {},
        /*requestTimeout*/ TDuration::Seconds(4)));

    EXPECT_FALSE(rspOrError.IsOK());
}

TEST_F(TDataNodeTest, ProbePutBlocksCancelChunk)
{
    std::vector<TSessionId> sessionIds;

    for (int i = 0; i < 100; ++i) {
        TSessionId sessionId(MakeRandomId(EObjectType::Chunk, TCellTag(0xf003)), GenericMediumIndex);
        sessionIds.push_back(sessionId);
        WaitFor(StartChunk(sessionId, true, false, false))
            .ThrowOnError();
    }

    for (const auto& sessionId: sessionIds) {
        for (int i = 0; i < 100; ++i) {
            YT_UNUSED_FUTURE(ProbePutBlocks(sessionId, 5_GB + RandomNumber<unsigned>() % 1000 * 100_MB));
        }
    }

    for (int i = 0; i < std::ssize(sessionIds) / 2; ++i) {
        WaitFor(CancelChunk(sessionIds[i]))
            .ThrowOnError();
    }

    for (int i = std::ssize(sessionIds) / 2; i < std::ssize(sessionIds); ++i) {
        for (int j = 0; j < 100; ++j) {
            YT_UNUSED_FUTURE(ProbePutBlocks(sessionIds[i],  5_GB + RandomNumber<unsigned>() % 1000 * 100_MB));
        }
    }

    for (int i = std::ssize(sessionIds) / 2; i < std::ssize(sessionIds); ++i) {
        WaitFor(CancelChunk(sessionIds[i]))
            .ThrowOnError();
    }
}


TEST_F(TDataNodeTest, ProbePutBlocksFinishChunk)
{
    std::vector<TSessionId> sessionIds;

    for (int i = 0; i < 100; ++i) {
        TSessionId sessionId(MakeRandomId(EObjectType::Chunk, TCellTag(0xf003)), GenericMediumIndex);
        sessionIds.push_back(sessionId);
        WaitFor(StartChunk(sessionId, true, false, false))
            .ThrowOnError();
    }

    for (const auto& sessionId: sessionIds) {
        for (int i = 0; i < 100; ++i) {
            YT_UNUSED_FUTURE(ProbePutBlocks(sessionId, 5_GB + RandomNumber<unsigned>() % 1000 * 100_MB));
        }
    }

    for (int i = 0; i < std::ssize(sessionIds) / 2; ++i) {
        WaitFor(FinishChunk(sessionIds[i], 0))
            .ThrowOnError();
    }

    for (int i = std::ssize(sessionIds) / 2; i < std::ssize(sessionIds); ++i) {
        for (int j = 0; j < 100; ++j) {
            YT_UNUSED_FUTURE(ProbePutBlocks(sessionIds[i], 5_GB + RandomNumber<unsigned>() % 1000 * 100_MB));
        }
    }

    for (int i = std::ssize(sessionIds) / 2; i < std::ssize(sessionIds); ++i) {
        WaitFor(FinishChunk(sessionIds[i], 0))
            .ThrowOnError();
    }
}

TEST_P(TJournalChunkWorkloadCategoryTest, JournalChunkUsesPassedWorkloadCategory)
{
    auto workloadCategory = GetParam();
    auto sessionId = CreateJournalSessionId();
    auto ioEngineModel = GetStoreLocationIOWorkloadModel();
    ASSERT_TRUE(ioEngineModel);

    TRandomGenerator generator{RandomNumber<ui64>()};
    const int blockCount = 4;
    auto blocks = CreateBlocks(blockCount, 1_KB, generator);
    auto cummulativeBlockSize = CalculateCummulativeBlockSize(blocks);

    WaitFor(StartChunk(
        sessionId,
        /*useProbePutBlocks*/ false,
        /*preallocateDiskSpace*/ false,
        /*useDirectIo*/ false,
        TWorkloadDescriptor(workloadCategory)))
        .ThrowOnError();

    WaitFor(PutBlocks(sessionId, blocks, /*firstBlockIndex*/ 0, cummulativeBlockSize).AsVoid())
        .ThrowOnError();
    WaitFor(FlushBlocks(sessionId, blockCount - 1))
        .ThrowOnError();
    WaitFor(FinishChunk(sessionId, blockCount))
        .ThrowOnError();

    auto writeRequestCount = WaitForWriteRequestCount(
        ioEngineModel,
        workloadCategory);
    ASSERT_TRUE(writeRequestCount);
    EXPECT_GT(*writeRequestCount, 0);
}

INSTANTIATE_TEST_SUITE_P(
    TJournalChunkWorkloadCategoryTest,
    TJournalChunkWorkloadCategoryTest,
    ::testing::Values(
        EWorkloadCategory::UserBatch,
        EWorkloadCategory::SystemTabletLogging,
        EWorkloadCategory::UserInteractive,
        EWorkloadCategory::SystemTabletCompaction),
    [] (const auto& info) {
        return ToString(info.param);
    });

TEST_P(TWriteTest, DuplicateWrite)
{
    auto testCase = GetParam();
    constexpr int RandomSeed = 42;
    TRandomGenerator generator(RandomSeed);
    std::mt19937 shuffleGenerator(RandomSeed);

    TSessionId sessionId(MakeRandomId(EObjectType::Chunk, TCellTag(0xf003)), GenericMediumIndex);
    int blockCount = testCase.BlockCount;
    int blockSize = testCase.BlockSize;

    auto blocks = CreateBlocks(blockCount, blockSize, generator);
    WaitFor(StartChunk(sessionId, /*useProbePutBlocks*/ false, testCase.PreallocateDiskSpace, testCase.UseDirectIo, /*workloadDescriptor*/ {}, /*disableSendBlocks*/ true))
        .ThrowOnError();

    auto putBlocks = [&] {
        auto cummulativeBlockSize = CalculateCummulativeBlockSize(blocks);

        std::vector<TFuture<void>> putBlocks(blocks.size() * 2);
        std::vector<int> indices(blocks.size() * 2);
        std::iota(std::begin(indices), std::end(indices), 0);
        std::shuffle(std::begin(indices), std::end(indices), shuffleGenerator);
        for (auto i : indices) {
            auto blockIndex = i % std::ssize(blocks);
            putBlocks[i] = PutBlocks(sessionId, {blocks[blockIndex]}, blockIndex, cummulativeBlockSize).AsVoid();
        }
        WaitFor(AllSucceeded(putBlocks))
            .ThrowOnError();
    };

    putBlocks();

    auto session = GetDataNodeBootstrap()->GetSessionManager()->GetSessionOrThrow(sessionId.ChunkId);
    WaitForPredicate([&] {
        return session->GetMemoryUsage() == 0;
    }, "Blocks were not written and released");

    putBlocks();

    WaitFor(FlushBlocks(sessionId, blockCount - 1))
        .ThrowOnError();

    WaitFor(FinishChunk(sessionId, blockCount))
        .ThrowOnError();
}

TEST_P(TWriteTest, RandomWrite)
{
    auto testCase = GetParam();

    TSessionId sessionId(MakeRandomId(EObjectType::Chunk, TCellTag(0xf003)), GenericMediumIndex);
    int blockCount = testCase.BlockCount;
    int blockSize = testCase.BlockSize;
    auto blocks = FillWithRandomBlocks(
        sessionId,
        blockCount,
        blockSize,
        testCase.UseProbePutBlocks,
        testCase.PreallocateDiskSpace,
        testCase.UseDirectIo);

    std::vector<int> blockIndices(blockCount);
    std::iota(blockIndices.begin(), blockIndices.end(), 0);
    std::vector<TBlock> fetchedBlocks(blockCount);
    std::transform(blockIndices.begin(), blockIndices.end(), fetchedBlocks.begin(), [&] (int blockIndex) {
        return blocks[blockIndex];
    });
    auto rspOrError = WaitFor(GetBlockSet(sessionId.ChunkId, blockIndices, false, false, true));
    YT_VERIFY(rspOrError.IsOK());
    auto rsp = rspOrError.Value();
    auto gotBlocks = GetRpcAttachedBlocks(rsp);
    EXPECT_EQ(gotBlocks.size(), fetchedBlocks.size());
    EXPECT_EQ(BlocksToChecksums(gotBlocks), BlocksToChecksums(fetchedBlocks));
}

INSTANTIATE_TEST_SUITE_P(
    TWriteTest,
    TWriteTest,
    ::testing::ValuesIn(GenerateWriteTestParams())
);

////////////////////////////////////////////////////////////////////////////////

class TJournalSessionTest
    : public TDataNodeTest
{ };

TEST_F(TJournalSessionTest, PutBlocksDuplicatesAndGaps)
{
    TSessionId sessionId(MakeRandomId(EObjectType::JournalChunk, TCellTag(0xf003)), GenericMediumIndex);
    WaitFor(StartChunk(sessionId, /*useProbePutBlocks*/ false, /*preallocateDiskSpace*/ false, /*useDirectIo*/ false))
        .ThrowOnError();

    TRandomGenerator generator(42);
    auto records = CreateBlocks(/*count*/ 5, /*blockSize*/ 10, generator);
    auto cumulativeBlockSize = CalculateCummulativeBlockSize(records);

    WaitFor(PutBlocks(sessionId, records, /*firstBlockIndex*/ 0, cumulativeBlockSize).AsVoid())
        .ThrowOnError();
    WaitFor(FlushBlocks(sessionId, /*blockIndex*/ 4))
        .ThrowOnError();

    // A request starting past the changelog end is rejected with a dedicated
    // error code.
    auto gapResult = WaitFor(PutBlocks(sessionId, records, /*firstBlockIndex*/ 7, cumulativeBlockSize).AsVoid());
    EXPECT_FALSE(gapResult.IsOK());
    EXPECT_TRUE(gapResult.FindMatching(NChunkClient::EErrorCode::MissingJournalChunkRecord))
        << ToString(gapResult);

    // A duplicate ending exactly at the changelog end is skipped.
    auto exactDuplicateResult = WaitFor(PutBlocks(sessionId, records, /*firstBlockIndex*/ 0, cumulativeBlockSize).AsVoid());
    EXPECT_TRUE(exactDuplicateResult.IsOK())
        << ToString(exactDuplicateResult);

    // A stale duplicate ending strictly before the changelog end must be
    // skipped as well.
    std::vector<TBlock> stalePrefix(records.begin(), records.begin() + 3);
    auto staleDuplicateResult = WaitFor(PutBlocks(sessionId, stalePrefix, /*firstBlockIndex*/ 0, cumulativeBlockSize).AsVoid());
    EXPECT_TRUE(staleDuplicateResult.IsOK())
        << ToString(staleDuplicateResult);

    // The session remains usable afterwards.
    auto tailRecords = CreateBlocks(/*count*/ 3, /*blockSize*/ 10, generator);
    WaitFor(PutBlocks(sessionId, tailRecords, /*firstBlockIndex*/ 5, cumulativeBlockSize).AsVoid())
        .ThrowOnError();
    WaitFor(FlushBlocks(sessionId, /*blockIndex*/ 7))
        .ThrowOnError();

    WaitFor(CancelChunk(sessionId))
        .ThrowOnError();
}

TEST_F(TDataNodeTest, DuplicatePutBlocksDoNotMakeUsedSpaceNegative)
{
    const auto& locations = GetDataNodeBootstrap()->GetChunkStore()->Locations();
    ASSERT_EQ(locations.size(), 1u);
    const auto& location = locations.front();
    const auto initialUsedSpace = location->GetUsedSpace();
    ASSERT_EQ(initialUsedSpace, 0);
    TSessionId sessionId(MakeRandomId(EObjectType::Chunk, TCellTag(0xf003)), GenericMediumIndex);
    WaitFor(StartChunk(sessionId, /*useProbePutBlocks*/ false, /*preallocateDiskSpace*/ false, /*useDirectIo*/ false))
        .ThrowOnError();
    TRandomGenerator generator{RandomNumber<ui64>()};
    auto blocks = CreateBlocks(/*blockCount*/ 1, /*blockSize*/ 1_KB, generator);
    auto cumulativeBlockSize = CalculateCummulativeBlockSize(blocks);
    WaitFor(PutBlocks(sessionId, blocks, /*firstBlockIndex*/ 0, cumulativeBlockSize))
        .ThrowOnError();
    WaitFor(PutBlocks(sessionId, blocks, /*firstBlockIndex*/ 0, cumulativeBlockSize))
        .ThrowOnError();
    WaitFor(CancelChunk(sessionId, /*waitForCancelation*/ true))
        .ThrowOnError();
    EXPECT_GE(location->GetUsedSpace(), 0);
    EXPECT_EQ(location->GetUsedSpace(), initialUsedSpace);
}

TEST_F(TDataNodeTest, ReturnsAllyReplicaNodeDescriptorsWhenRequested)
{
    TSessionId sessionId(MakeRandomId(EObjectType::Chunk, TCellTag(0xf003)), GenericMediumIndex);
    FillWithRandomBlocks(sessionId, /*blockCount*/ 1, /*blockSize*/ 1_KB);

    auto allyNodeId = NNodeTrackerClient::TNodeId(42);
    auto allyAddress = std::string("ally-node:9012");
    GetDataNodeBootstrap()->GetNodeDirectory()->AddDescriptor(
        allyNodeId,
        NNodeTrackerClient::TNodeDescriptor(allyAddress));

    NChunkClient::NProto::TChunkReplicaAnnouncement announcement;
    ToProto(announcement.mutable_chunk_id(), sessionId.ChunkId);
    announcement.add_replicas(
        ToProto(TChunkReplicaWithMedium(
            allyNodeId,
            GenericChunkReplicaIndex,
            DefaultStoreMediumIndex)));
    announcement.set_revision(10);
    std::vector<const NChunkClient::NProto::TChunkReplicaAnnouncement*> announcements{&announcement};
    GetDataNodeBootstrap()->GetAllyReplicaManager()->OnAnnouncementsReceived(
        announcements,
        NNodeTrackerClient::TNodeId(1));

    auto expectAllyDescriptor = [&] (const NNodeTrackerClient::NProto::TNodeDirectory& protoDirectory) {
        auto directory = New<NNodeTrackerClient::TNodeDirectory>();
        directory->MergeFrom(protoDirectory);
        const auto* descriptor = directory->FindDescriptor(allyNodeId);
        ASSERT_NE(descriptor, nullptr);
        EXPECT_EQ(descriptor->GetDefaultAddress(), allyAddress);
    };

    // ProbeBlockSet.
    {
        auto rspWithout = WaitFor(ProbeBlockSet(sessionId.ChunkId, {0}, /*fetchNodeDescriptors*/ false))
            .ValueOrThrow();
        EXPECT_GT(rspWithout->ally_replicas().replicas_size(), 0);
        EXPECT_FALSE(rspWithout->has_node_directory());

        auto rspWith = WaitFor(ProbeBlockSet(sessionId.ChunkId, {0}, /*fetchNodeDescriptors*/ true))
            .ValueOrThrow();
        EXPECT_GT(rspWith->ally_replicas().replicas_size(), 0);
        ASSERT_TRUE(rspWith->has_node_directory());
        expectAllyDescriptor(rspWith->node_directory());
    }

    // GetBlockSet.
    {
        auto rspWithout = WaitFor(GetBlockSet(
            sessionId.ChunkId,
            {0},
            /*populateCache*/ false,
            /*fetchFromCache*/ false,
            /*fetchFromDisk*/ true,
            /*workloadDescriptor*/ {},
            /*requestTimeout*/ {},
            /*ioConsumed*/ {},
            /*ioFairShareWeight*/ {},
            /*fetchNodeDescriptors*/ false))
            .ValueOrThrow();
        EXPECT_GT(rspWithout->ally_replicas().replicas_size(), 0);
        EXPECT_FALSE(rspWithout->has_node_directory());

        auto rspWith = WaitFor(GetBlockSet(
            sessionId.ChunkId,
            {0},
            /*populateCache*/ false,
            /*fetchFromCache*/ false,
            /*fetchFromDisk*/ true,
            /*workloadDescriptor*/ {},
            /*requestTimeout*/ {},
            /*ioConsumed*/ {},
            /*ioFairShareWeight*/ {},
            /*fetchNodeDescriptors*/ true))
            .ValueOrThrow();
        EXPECT_GT(rspWith->ally_replicas().replicas_size(), 0);
        ASSERT_TRUE(rspWith->has_node_directory());
        expectAllyDescriptor(rspWith->node_directory());
    }

    // ProbeChunkSet.
    {
        auto rspWithout = WaitFor(ProbeChunkSet({sessionId.ChunkId}, /*fetchNodeDescriptors*/ false))
            .ValueOrThrow();
        ASSERT_EQ(rspWithout->subresponses_size(), 1);
        EXPECT_GT(rspWithout->subresponses(0).ally_replicas().replicas_size(), 0);
        EXPECT_FALSE(rspWithout->has_node_directory());

        auto rspWith = WaitFor(ProbeChunkSet({sessionId.ChunkId}, /*fetchNodeDescriptors*/ true))
            .ValueOrThrow();
        ASSERT_EQ(rspWith->subresponses_size(), 1);
        EXPECT_GT(rspWith->subresponses(0).ally_replicas().replicas_size(), 0);
        ASSERT_TRUE(rspWith->has_node_directory());
        expectAllyDescriptor(rspWith->node_directory());
    }

    // GetChunkFragmentSet.
    {
        auto rspWithout = WaitFor(GetChunkFragmentSet({sessionId.ChunkId}, /*fetchNodeDescriptors*/ false))
            .ValueOrThrow();
        ASSERT_EQ(rspWithout->subresponses_size(), 1);
        EXPECT_GT(rspWithout->subresponses(0).ally_replicas().replicas_size(), 0);
        EXPECT_FALSE(rspWithout->has_node_directory());

        auto rspWith = WaitFor(GetChunkFragmentSet({sessionId.ChunkId}, /*fetchNodeDescriptors*/ true))
            .ValueOrThrow();
        ASSERT_EQ(rspWith->subresponses_size(), 1);
        EXPECT_GT(rspWith->subresponses(0).ally_replicas().replicas_size(), 0);
        ASSERT_TRUE(rspWith->has_node_directory());
        expectAllyDescriptor(rspWith->node_directory());
    }
}

////////////////////////////////////////////////////////////////////////////////

}
