#include <yt/yt/flow/library/cpp/controller/throttler_host.h>

#include <yt/yt/flow/library/cpp/common/spec.h>

#include <yt/yt/flow/library/cpp/distributed_throttler/service_proxy.h>

#include <yt/yt/core/concurrency/action_queue.h>
#include <yt/yt/core/concurrency/scheduler_api.h>

#include <yt/yt/core/misc/protobuf_helpers.h>

#include <yt/yt/core/rpc/local_channel.h>
#include <yt/yt/core/rpc/local_server.h>
#include <yt/yt/core/rpc/server.h>

#include <yt/yt/core/test_framework/framework.h>

namespace NYT::NFlow::NController {
namespace {

using namespace NConcurrency;

using NYT::FromProto;

////////////////////////////////////////////////////////////////////////////////

TEST(TThrottlerHostTest, RoutesDynamicModesAndRejectsRemovedNames)
{
    auto queue = New<TActionQueue>("ThrottlerHostTest");
    auto pipelinePath = NYPath::TRichYPath("//pipeline");
    pipelinePath.SetCluster("test");
    auto host = CreateThrottlerHost(queue->GetInvoker(), std::move(pipelinePath));
    auto spec = New<TDynamicPipelineSpec>();
    spec->Throttlers[TThrottlerId("prefetching")] = New<TDynamicThrottlerSpec>();
    auto adaptive = New<TDynamicThrottlerSpec>();
    adaptive->Mode = EThrottlerMode::Adaptive;
    adaptive->Limit = 6000;
    auto high = New<TDynamicThrottlerClassSpec>();
    high->Weight = 3;
    adaptive->Classes.emplace(TQuotaClassId("high"), high);
    spec->Throttlers[TThrottlerId("adaptive")] = adaptive;
    host->Reconfigure(spec);
    auto server = NRpc::CreateLocalServer();
    server->RegisterService(host->GetRpcService());
    server->Start();

    NDistributedThrottler::TDistributedThrottlerServiceProxy proxy(NRpc::CreateLocalChannel(server));
    auto requestQuota = [&] (const std::string& name) {
        auto request = proxy.RequestQuota();
        request->SetTimeout(TDuration::Seconds(5));
        request->set_throttler_id(name);
        request->set_client_id("test");
        request->set_amount(1);
        request->set_timestamp(0);
        return WaitFor(request->Invoke());
    };
    EXPECT_TRUE(requestQuota("prefetching").IsOK());
    auto error = requestQuota("adaptive");
    EXPECT_FALSE(error.IsOK());
    EXPECT_TRUE(error.FindMatching(EErrorCode::ThrottlerConfigurationMismatch));

    auto handshake = [&] {
        auto request = proxy.AdaptiveHandshake();
        request->SetTimeout(TDuration::Seconds(2));
        request->set_throttler_id("adaptive");
        request->set_worker_id("worker");
        return WaitFor(request->Invoke())
            .ValueOrThrow()
            ->session_id();
    };
    auto sessionId = handshake();
    auto exchange = [&] {
        auto request = proxy.AdaptiveHeartbeat();
        request->SetTimeout(TDuration::Seconds(2));
        request->set_throttler_id("adaptive");
        request->set_worker_id("worker");
        request->set_session_id(sessionId);
        request->set_sequence(1);
        for (const auto& [id, classId] : {std::pair{"first", "default"}, std::pair{"second", "high"}}) {
            auto* sample = request->add_samples();
            sample->set_client_id(id);
            sample->set_class_id(classId);
            sample->set_computation_id("stage");
            sample->set_priority(42);
            sample->set_admitted(0);
            sample->set_active(true);
        }
        return WaitFor(request->Invoke());
    };
    auto first = exchange();
    EXPECT_TRUE(first.IsOK()) << ToString(first);
    if (first.IsOK()) {
        EXPECT_EQ(first.Value()->rate(), 6000);
        EXPECT_EQ(FromProto<TDuration>(first.Value()->lease_timeout()), TDuration::Seconds(30));
        const auto& weights = first.Value()->class_weights();
        auto it = weights.find("high");
        ASSERT_NE(it, weights.end());
        EXPECT_EQ(it->second, high->Weight);
        EXPECT_EQ(first.Value()->client_weights().at("first"), 1);
        EXPECT_EQ(first.Value()->client_weights().at("second"), 1);
    }
    host->Reconfigure(New<TDynamicPipelineSpec>());
    EXPECT_FALSE(exchange().IsOK());
    EXPECT_FALSE(requestQuota("prefetching").IsOK());
    auto updated = CloneYsonStruct(spec);
    GetOrCrash(updated->Throttlers, TThrottlerId("adaptive"))->Mode = EThrottlerMode::Prefetching;
    host->Reconfigure(updated);
    EXPECT_TRUE(requestQuota("adaptive").IsOK());
    EXPECT_TRUE(exchange().FindMatching(EErrorCode::ThrottlerConfigurationMismatch));
    host->Reconfigure(spec);
    EXPECT_TRUE(exchange()
            .ValueOrThrow()
            ->handshake_required());
    sessionId = handshake();
    auto restarted = exchange();
    ASSERT_TRUE(restarted.IsOK()) << ToString(restarted);
    EXPECT_EQ(restarted.Value()->rate(), 6000);

    YT_UNUSED_FUTURE(server->Stop());
    server.Reset();
    host.Reset();
    queue->Shutdown();
}

////////////////////////////////////////////////////////////////////////////////

} // namespace
} // namespace NYT::NFlow::NController
