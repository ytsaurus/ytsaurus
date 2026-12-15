#include <yt/yt/core/test_framework/framework.h>

#include <yt/yt/core/concurrency/scheduler_api.h>

#include <yt/yt/core/rpc/client.h>
#include <yt/yt/core/rpc/config.h>
#include <yt/yt/core/rpc/dispatcher.h>
#include <yt/yt/core/rpc/dynamic_channel_pool.h>
#include <yt/yt/core/rpc/null_channel.h>
#include <yt/yt/core/rpc/peer_discovery.h>

#include <yt/yt/core/ytree/helpers.h>

namespace NYT::NRpc {
namespace {

using namespace NConcurrency;
using namespace NYTree;

using testing::_;
using testing::Return;
using testing::Test;

////////////////////////////////////////////////////////////////////////////////

class TMockPeerDiscovery
    : public IPeerDiscovery
{
public:
    MOCK_METHOD(
        TFuture<TPeerDiscoveryResponse>,
        Discover,
        (IChannelPtr, const std::string&, TDuration, TDuration, const std::string&),
        (override));
};

////////////////////////////////////////////////////////////////////////////////

class TDynamicChannelPoolTest
    : public Test
{
protected:
    static constexpr auto TestTimeout = TDuration::Seconds(5);

    const TIntrusivePtr<TMockPeerDiscovery> PeerDiscovery_ = New<TMockPeerDiscovery>();
    const TPromise<TPeerDiscoveryResponse> HungDiscover_ = NewPromise<TPeerDiscoveryResponse>();
    const TFuture<TPeerDiscoveryResponse> SuccessfulDiscover_ = MakeFuture(TPeerDiscoveryResponse{
        .IsUp = true,
        .Addresses = {},
    });

    TDynamicChannelPoolPtr CreatePool(
        const std::vector<std::string>& addresses,
        int maxConcurrentDiscoverRequests = 1,
        TDuration discoverTimeout = TDuration::MilliSeconds(50))
    {
        auto config = New<TDynamicChannelPoolConfig>();
        config->DiscoverTimeout = discoverTimeout;
        config->MaxConcurrentDiscoverRequests = maxConcurrentDiscoverRequests;

        auto pool = New<TDynamicChannelPool>(
            std::move(config),
            GetNullChannelFactory(),
            /*endpointDescription*/ "test-pool",
            CreateEphemeralAttributes(),
            /*serviceName*/ "TestService",
            PeerDiscovery_);
        pool->SetPeers(addresses);
        return pool;
    }

    static IClientRequestPtr CreateStickyRequest()
    {
        TGenericProxy proxy(CreateNullChannel("proxy"), TServiceDescriptor("TestService"));
        const auto request = proxy.Discover();
        request->Header().MutableExtension(NProto::TBalancingExt::balancing_ext)->set_enable_stickiness(true);
        return request;
    }
};

////////////////////////////////////////////////////////////////////////////////

TEST_F(TDynamicChannelPoolTest, HungDiscoverCompletesWaitingRequestWithError)
{
    EXPECT_CALL(*PeerDiscovery_, Discover(_, _, _, _, _))
        .WillOnce(Return(HungDiscover_.ToFuture()));
    const auto pool = CreatePool({"proxy-1"});

    const auto result = WaitFor(pool->GetRandomChannel().WithTimeout(TestTimeout));
    EXPECT_EQ(result.GetCode(), NRpc::EErrorCode::Unavailable) << ToString(TError(result));
    EXPECT_TRUE(result.FindMatching(NYT::EErrorCode::Timeout).has_value());
}

TEST_F(TDynamicChannelPoolTest, HungDiscoverDoesNotBlockTheNextPeer)
{
    EXPECT_CALL(*PeerDiscovery_, Discover(_, _, _, _, _))
        .WillOnce(Return(HungDiscover_.ToFuture()))
        .WillOnce(Return(SuccessfulDiscover_));
    const auto pool = CreatePool({"proxy-1", "proxy-2"});

    const auto result = WaitFor(pool->GetRandomChannel().WithTimeout(TestTimeout));
    ASSERT_TRUE(result.IsOK()) << ToString(TError(result));
    EXPECT_TRUE(result.Value());
}

TEST_F(TDynamicChannelPoolTest, HungDiscoverDoesNotFailSessionWithViablePeer)
{
    EXPECT_CALL(*PeerDiscovery_, Discover(_, _, _, _, _))
        .WillOnce(Return(SuccessfulDiscover_))
        .WillOnce(Return(HungDiscover_.ToFuture()));
    const auto pool = CreatePool({"proxy-1", "proxy-2"});

    const auto result = WaitFor(pool->GetChannel(CreateStickyRequest()).WithTimeout(TestTimeout));
    ASSERT_TRUE(result.IsOK()) << ToString(TError(result));
    EXPECT_TRUE(result.Value());
}

TEST_F(TDynamicChannelPoolTest, LateDiscoverTimeoutKeepsPeerFromNewSession)
{
    EXPECT_CALL(*PeerDiscovery_, Discover(_, "proxy-1", _, _, _))
        .WillOnce(Return(MakeFuture<TPeerDiscoveryResponse>(
            TError(NRpc::EErrorCode::GlobalDiscoveryError, "Discovery failed"))));
    EXPECT_CALL(*PeerDiscovery_, Discover(_, "proxy-2", _, _, _))
        .WillOnce(Return(HungDiscover_.ToFuture()))
        .WillOnce(Return(SuccessfulDiscover_));
    const auto pool = CreatePool(
        {"proxy-1", "proxy-2"},
        /*maxConcurrentDiscoverRequests*/ 2,
        /*discoverTimeout*/ TDuration::Minutes(1));

    const auto failedSession = WaitFor(pool->GetRandomChannel().WithTimeout(TestTimeout));
    ASSERT_TRUE(failedSession.FindMatching(NRpc::EErrorCode::GlobalDiscoveryError).has_value());

    const auto& lightInvoker = TDispatcher::Get()->GetLightInvoker();
    const auto newChannel = WaitFor(BIND([pool] {
        pool->SetPeers({"proxy-2"});
        return pool->GetChannel(CreateStickyRequest());
    }).AsyncVia(lightInvoker).Run().WithTimeout(TestTimeout));
    ASSERT_TRUE(newChannel.IsOK()) << ToString(TError(newChannel));

    HungDiscover_.Set(TError(NYT::EErrorCode::Timeout, "Discovery timed out"));
    // Queue the lookup behind the response callback on the same invoker.
    const auto channelAfterTimeout = WaitFor(BIND([pool] {
        return pool->GetRandomChannel();
    }).AsyncVia(lightInvoker).Run().WithTimeout(TestTimeout));
    ASSERT_TRUE(channelAfterTimeout.IsOK()) << ToString(TError(channelAfterTimeout));
    EXPECT_EQ(channelAfterTimeout.Value(), newChannel.Value());
}

////////////////////////////////////////////////////////////////////////////////

} // namespace
} // namespace NYT::NRpc
