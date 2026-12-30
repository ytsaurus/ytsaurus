#include <yt/yt/flow/library/cpp/common/spec.h>

#include <yt/yt/flow/library/cpp/distributed_throttler/adaptive/controller.h>

#include <yt/yt/flow/library/cpp/distributed_throttler/factory.h>
#include <yt/yt/flow/library/cpp/distributed_throttler/server.h>

#include <yt/yt/flow/library/cpp/status_profiler/status_profiler.h>

#include <yt/yt/core/concurrency/action_queue.h>
#include <yt/yt/core/concurrency/delayed_executor.h>
#include <yt/yt/core/concurrency/scheduler_api.h>
#include <yt/yt/core/concurrency/suspendable_invoker.h>

#include <yt/yt/core/rpc/config.h>
#include <yt/yt/core/rpc/local_channel.h>
#include <yt/yt/core/rpc/local_server.h>
#include <yt/yt/core/rpc/server.h>

#include <yt/yt/core/test_framework/framework.h>

#include <yt/yt/core/ytree/convert.h>
#include <yt/yt/core/ytree/fluent.h>

#include <yt/yt/library/profiling/solomon/registry.h>

namespace NYT::NFlow::NDistributedThrottler {
namespace {

using namespace NConcurrency;

////////////////////////////////////////////////////////////////////////////////

class TDistributedThrottlerFactoryTest
    : public ::testing::Test
{
protected:
    const NProfiling::TSolomonRegistryPtr Registry_ = New<NProfiling::TSolomonRegistry>();
    TActionQueuePtr Queue_;
    ISuspendableInvokerPtr ServerInvoker_;
    NRpc::IServerPtr Server_;
    TAdaptiveThrottlerControllerPtr AdaptiveController_;
    IDistributedThrottlerServicePtr Service_;
    IWorkerThrottlerFactoryPtr WorkerFactory_;
    int NextClientId_ = 0;

    void SetUp() override
    {
        Queue_ = New<TActionQueue>("Test");
        ServerInvoker_ = CreateSuspendableInvoker(Queue_->GetInvoker());
        Server_ = NRpc::CreateLocalServer();
        Registry_->SetWindowSize(12);
        AdaptiveController_ = New<TAdaptiveThrottlerController>(ServerInvoker_, NProfiling::TProfiler(Registry_, "/controller/adaptive"));
        Service_ = CreateDistributedThrottlerServiceWithAdaptiveController(
            New<TDistributedThrottlerServiceConfig>(),
            ServerInvoker_,
            {},
            {},
            AdaptiveController_);
        Server_->RegisterService(Service_->GetRpcService());
        Server_->Start();
        WorkerFactory_ = CreateWorkerThrottlerFactory({}, NRpc::CreateLocalChannel(Server_), NProfiling::TProfiler(Registry_, "/worker").WithMemOnly());
    }

    void TearDown() override
    {
        WorkerFactory_.Reset();
        YT_UNUSED_FUTURE(Server_->Stop());
        Service_.Reset();
        Queue_->Shutdown();
    }

    void ReconfigureServer(
        std::initializer_list<std::pair<std::string, TDynamicThrottlerSpecPtr>> specs)
    {
        auto config = New<TDistributedThrottlerServiceConfig>();
        THashMap<TThrottlerId, TDynamicThrottlerSpecPtr> adaptiveSpecs;
        for (const auto& [id, spec] : specs) {
            if (spec->Mode == EThrottlerMode::Adaptive) {
                adaptiveSpecs.emplace(id, spec);
            } else {
                auto bucket = New<TDistributedThrottlerBucketConfig>();
                bucket->Throttler = spec->BuildThroughputConfig();
                bucket->ClassWeights = spec->BuildClassWeights();
                config->Throttlers.emplace(id, bucket);
            }
        }
        AdaptiveController_->Reconfigure(adaptiveSpecs);
        Service_->Reconfigure(config);
    }

    IJobThrottlerFactoryPtr MakeFactory(
        std::initializer_list<std::pair<std::string, TDynamicThrottlerSpecPtr>> specs)
    {
        WorkerFactory_->Reconfigure(MakeSpecs(specs));
        return WorkerFactory_->CreateFactory(ToString(++NextClientId_),
            CreateSyncStatusProfiler(),
            NLogging::TLogger("TestClient"),
            NProfiling::TProfiler(Registry_, "/worker/computation/throttlers").WithTag("computation_id", "stage"));
    }

    static TDynamicThrottlerSpecPtr MakeSpec(double limit, EThrottlerMode mode = EThrottlerMode::Prefetching)
    {
        auto spec = New<TDynamicThrottlerSpec>();
        spec->Mode = mode;
        spec->Limit = limit;
        spec->RequestPeriod = TDuration::MilliSeconds(50);
        spec->RpcTimeout = TDuration::Minutes(1);
        return spec;
    }

    static THashMap<NFlow::TThrottlerId, TDynamicThrottlerSpecPtr> MakeSpecs(
        std::initializer_list<std::pair<std::string, TDynamicThrottlerSpecPtr>> specs)
    {
        THashMap<NFlow::TThrottlerId, TDynamicThrottlerSpecPtr> result;
        for (const auto& [id, spec] : specs) {
            result.emplace(NFlow::TThrottlerId(id), spec);
        }
        return result;
    }
};

TEST_F(TDistributedThrottlerFactoryTest, ReadyQuotaIsConsumedSynchronously)
{
    auto spec = MakeSpec(1000);
    ReconfigureServer({{"api", spec}});
    auto factory = MakeFactory({{"api", spec}});
    auto handle = factory->GetClientOrThrow("api");
    handle->Release(10);
    auto ready = handle->Throttle(7);
    EXPECT_TRUE(ready.IsSet());
    EXPECT_EQ(handle->GetAvailable(), 3);
    EXPECT_TRUE(WaitFor(ready).IsOK());
}

TEST_F(TDistributedThrottlerFactoryTest, WorkerReconfigurationPreservesHandlesAndQuota)
{
    auto factory = MakeFactory({});
    EXPECT_FALSE(factory->TryGetClient("api"));
    EXPECT_THROW_WITH_SUBSTRING(factory->GetClientOrThrow("api"), "not configured");

    auto spec = MakeSpec(1000);
    spec->RequestPeriod = TDuration::Minutes(20);
    ReconfigureServer({{"api", spec}});
    WorkerFactory_->Reconfigure(MakeSpecs({{"api", spec}}));
    auto handle = factory->GetClientOrThrow("api");
    factory->SetQuotaClasses({{"api", "vip"}});
    ASSERT_TRUE(WaitFor(handle->Throttle(7)).IsOK());

    ReconfigureServer({{"api", MakeSpec(0)}});
    handle->Release(7);
    WorkerFactory_->Reconfigure(MakeSpecs({{"api", CloneYsonStruct(spec)}}));
    EXPECT_EQ(handle, factory->GetClientOrThrow("api"));
    EXPECT_TRUE(handle->TryAcquire(7));

    WorkerFactory_->Reconfigure({});
    EXPECT_FALSE(factory->TryGetClient("api"));
    EXPECT_FALSE(WaitFor(handle->Throttle(1)).IsOK());
    WorkerFactory_->Reconfigure(MakeSpecs({{"api", spec}}));
    EXPECT_EQ(handle, factory->TryGetClient("api"));
}

TEST_F(TDistributedThrottlerFactoryTest, AdaptiveHelpersExposeCreditAndJobQueue)
{
    auto spec = MakeSpec(10, EThrottlerMode::Adaptive);
    ReconfigureServer({{"api", spec}});
    auto factory = MakeFactory({{"api", spec}});
    auto client = factory->GetClientOrThrow("api");

    EXPECT_TRUE(client->IsOverdraft());
    EXPECT_EQ(TDuration::Max(), client->GetEstimatedOverdraftDuration());
    EXPECT_EQ(0, client->TryAcquireAvailable(0));
    client->Acquire(1);
    client->Release(1);

    WaitFor(client->Throttle(1000).WithTimeout(TDuration::Seconds(5)))
        .ThrowOnError();
    EXPECT_LT(client->GetAvailable(), 0);
    EXPECT_TRUE(client->IsOverdraft());
    EXPECT_EQ(0, client->TryAcquireAvailable(10));
    EXPECT_EQ(TDuration::Zero(), client->GetEstimatedOverdraftDuration());

    auto pending = client->Throttle(20);
    EXPECT_EQ(20, client->GetQueueTotalAmount());
    EXPECT_EQ(TDuration::Seconds(2), client->GetEstimatedOverdraftDuration());
    pending.Cancel(TError("Test finished"));
}

TEST_F(TDistributedThrottlerFactoryTest, AdaptiveMetricsFollowGrantsAndReconfiguration)
{
    auto readSensor = [&] (TStringBuf name, const std::string& classId = {}) {
        return NYTree::ConvertTo<double>(NYTree::BuildYsonStringFluently().Do([&] (NYTree::TFluentAny fluent) {
            NProfiling::TTagList tags{{"throttler_id", "api"}};
            if (!classId.empty()) {
                tags.emplace_back("quota_class", classId);
            }
            Registry_->ReadRecentSensorValues(Format("yt/%v", name), tags, {}, fluent);
        }));
    };
    auto zero = MakeSpec(0, EThrottlerMode::Adaptive);
    zero->Adaptive->HeartbeatPeriod = TDuration::MilliSeconds(50);
    ReconfigureServer({{"api", zero}});
    Registry_->Collect();
    EXPECT_EQ(0, readSensor("controller/adaptive/limit"));

    auto factory = MakeFactory({{"api", zero}});
    auto handle = factory->GetClientOrThrow("api");
    auto pending = handle->Throttle(11);
    Registry_->Collect();
    EXPECT_EQ(11, readSensor("worker/computation/throttlers/queue_size"));

    auto unlimited = CloneYsonStruct(zero);
    unlimited->Limit.reset();
    auto& vip = unlimited->Classes[NFlow::TQuotaClassId("vip")];
    vip = New<TDynamicThrottlerClassSpec>();
    vip->Weight = 100;
    ReconfigureServer({{"api", unlimited}});
    WorkerFactory_->Reconfigure(MakeSpecs({{"api", unlimited}}));
    WaitFor(pending.WithTimeout(TDuration::Seconds(5))).ThrowOnError();
    EXPECT_TRUE(handle->TryAcquire(50));
    EXPECT_EQ(10, handle->TryAcquireAvailable(10));
    Registry_->Collect();
    EXPECT_EQ(-1, readSensor("controller/adaptive/limit"));
    EXPECT_EQ(0, readSensor("worker/computation/throttlers/queue_size"));
    EXPECT_EQ(71, readSensor("worker/quota_class/granted", "default"));

    auto weighted = CloneYsonStruct(unlimited);
    weighted->UseClassWeightsAsLimit = true;
    factory->SetQuotaClasses({{"api", "vip"}});
    WaitFor(handle->Throttle(3).WithTimeout(TDuration::Seconds(5))).ThrowOnError();
    Registry_->Collect();
    EXPECT_EQ(3, readSensor("worker/quota_class/granted", "vip"));
    EXPECT_EQ(71, readSensor("worker/quota_class/granted", "default"));

    ReconfigureServer({{"api", weighted}});
    WorkerFactory_->Reconfigure(MakeSpecs({{"api", weighted}}));
    EXPECT_EQ(handle, factory->GetClientOrThrow("api"));
    WaitFor(handle->Throttle(1).WithTimeout(TDuration::Seconds(5))).ThrowOnError();
    handle->Acquire(15);
    Registry_->Collect();
    EXPECT_EQ(100, readSensor("controller/adaptive/limit"));
    EXPECT_EQ(100, readSensor("worker/allocated_rate"));
    EXPECT_EQ(19, readSensor("worker/quota_class/granted", "vip"));
}

TEST_F(TDistributedThrottlerFactoryTest, ModeChangesRebindExistingHandle)
{
    auto prefetching = MakeSpec(100);
    auto factory = MakeFactory({{"api", prefetching}});
    auto handle = factory->GetClientOrThrow("api");
    handle->Release(7);
    EXPECT_EQ(handle->GetAvailable(), 7);

    auto adaptive = MakeSpec(0, EThrottlerMode::Adaptive);
    ReconfigureServer({{"api", adaptive}});
    WorkerFactory_->Reconfigure(MakeSpecs({{"api", adaptive}}));
    EXPECT_EQ(handle, factory->GetClientOrThrow("api"));
    EXPECT_EQ(handle->GetAvailable(), 0);
    EXPECT_FALSE(handle->TryAcquire(1));
    auto pending = handle->Throttle(1);
    EXPECT_FALSE(pending.IsSet());

    WorkerFactory_->Reconfigure(MakeSpecs({{"api", prefetching}}));
    auto error = WaitFor(pending.WithTimeout(TDuration::Seconds(5)));
    EXPECT_TRUE(error.FindMatching(EErrorCode::ThrottlerConfigurationMismatch)) << ToString(error);
    EXPECT_EQ(handle, factory->GetClientOrThrow("api"));
    EXPECT_EQ(handle->GetAvailable(), 0);
    handle->Release(3);
    EXPECT_TRUE(handle->TryAcquire(3));
}

TEST_F(TDistributedThrottlerFactoryTest, TerminalQuotaErrorPersistsUntilClientReplacement)
{
    auto spec = MakeSpec(1000);
    auto factory = MakeFactory({{"api", spec}});
    auto handle = factory->GetClientOrThrow("api");
    handle->Release(1);
    ASSERT_EQ(handle->GetAvailable(), 1);

    WaitFor(ServerInvoker_->Suspend())
        .ThrowOnError();
    auto first = handle->Throttle(2);
    auto second = handle->Throttle(3);
    EXPECT_FALSE(first.IsSet());
    EXPECT_FALSE(second.IsSet());
    ServerInvoker_->Resume();

    EXPECT_THAT(ToString(WaitFor(first)), ::testing::HasSubstr("Unknown throttler"));
    EXPECT_THAT(ToString(WaitFor(second)), ::testing::HasSubstr("Unknown throttler"));
    ReconfigureServer({{"api", spec}});

    EXPECT_THAT(ToString(WaitFor(handle->Throttle(1))), ::testing::HasSubstr("Unknown throttler"));
    EXPECT_THROW_WITH_SUBSTRING(handle->TryAcquire(1), "Unknown throttler");
    EXPECT_THROW_WITH_SUBSTRING(handle->TryAcquireAvailable(1), "Unknown throttler");
    EXPECT_THROW_WITH_SUBSTRING(handle->Acquire(1), "Unknown throttler");
    EXPECT_THROW_WITH_SUBSTRING(handle->Release(1), "Unknown throttler");
    EXPECT_THROW_WITH_SUBSTRING(handle->GetAvailable(), "Unknown throttler");
    EXPECT_THROW_WITH_SUBSTRING(handle->IsOverdraft(), "Unknown throttler");
    EXPECT_THROW_WITH_SUBSTRING(handle->GetQueueTotalAmount(), "Unknown throttler");
    EXPECT_THROW_WITH_SUBSTRING(handle->GetEstimatedOverdraftDuration(), "Unknown throttler");

    auto updated = CloneYsonStruct(spec);
    updated->RpcTimeout = TDuration::Seconds(10);
    WorkerFactory_->Reconfigure(MakeSpecs({{"api", updated}}));
    EXPECT_EQ(handle, factory->GetClientOrThrow("api"));
    EXPECT_TRUE(WaitFor(handle->Throttle(1)).IsOK());
}

TEST_F(TDistributedThrottlerFactoryTest, PendingCallsSurviveClientReplacement)
{
    auto spec = MakeSpec(1000);
    ReconfigureServer({{"api", spec}});
    auto factory = MakeFactory({{"api", spec}});
    auto handle = factory->GetClientOrThrow("api");
    WaitFor(ServerInvoker_->Suspend())
        .ThrowOnError();
    auto pending = handle->Throttle(1);
    auto canceled = handle->Throttle(1);
    EXPECT_FALSE(pending.IsSet());
    EXPECT_FALSE(canceled.IsSet());

    auto updated = CloneYsonStruct(spec);
    updated->RpcTimeout = TDuration::Seconds(10);
    WorkerFactory_->Reconfigure(MakeSpecs({{"api", updated}}));
    canceled.Cancel(TError("Canceled by caller"));
    EXPECT_THAT(ToString(WaitFor(canceled.WithTimeout(TDuration::Seconds(3)))), ::testing::HasSubstr("Canceled by caller"));
    ServerInvoker_->Resume();
    EXPECT_TRUE(WaitFor(pending.WithTimeout(TDuration::Seconds(3))).IsOK());
}

TEST_F(TDistributedThrottlerFactoryTest, PendingRequestKeepsOriginalTimeout)
{
    auto spec = MakeSpec(0);
    spec->ThrottleTimeout = TDuration::MilliSeconds(100);
    ReconfigureServer({{"api", spec}});
    auto factory = MakeFactory({{"api", spec}});
    auto handle = factory->GetClientOrThrow("api");
    auto pending = handle->Throttle(1);
    auto updated = CloneYsonStruct(spec);
    updated->ThrottleTimeout = TDuration::Minutes(1);
    WorkerFactory_->Reconfigure(MakeSpecs({{"api", updated}}));
    auto result = WaitFor(pending.WithTimeout(TDuration::Seconds(3)));
    EXPECT_TRUE(result.FindMatching(NYT::EErrorCode::Timeout));
    EXPECT_THAT(ToString(result), ::testing::HasSubstr("Error waiting for distributed throttler"));

    ReconfigureServer({{"api", MakeSpec(1000)}});
    EXPECT_TRUE(WaitFor(handle->Throttle(1).WithTimeout(TDuration::Seconds(3))).IsOK());
}

TEST_F(TDistributedThrottlerFactoryTest, ModeMismatchFailsPendingRequest)
{
    for (auto mode : {EThrottlerMode::Adaptive, EThrottlerMode::Prefetching}) {
        SCOPED_TRACE(ToString(mode));
        auto otherMode = mode == EThrottlerMode::Adaptive ? EThrottlerMode::Prefetching : EThrottlerMode::Adaptive;
        ReconfigureServer({{"api", MakeSpec(100, otherMode)}});
        auto factory = MakeFactory({{"api", MakeSpec(100, mode)}});
        auto result = WaitFor(factory->GetClientOrThrow("api")->Throttle(1).WithTimeout(TDuration::Seconds(5)));
        EXPECT_TRUE(result.FindMatching(EErrorCode::ThrottlerConfigurationMismatch)) << ToString(result);
    }
}

TEST_F(TDistributedThrottlerFactoryTest, NewJobReplacesFailedAdaptivePool)
{
    auto spec = MakeSpec(100, EThrottlerMode::Adaptive);
    auto failedJob = MakeFactory({{"api", spec}});
    auto failed = failedJob->GetClientOrThrow("api");
    auto error = WaitFor(failed->Throttle(1).WithTimeout(TDuration::Seconds(5)));
    ASSERT_TRUE(error.FindMatching(EErrorCode::ThrottlerConfigurationMismatch)) << ToString(error);

    ReconfigureServer({{"api", spec}});
    auto restartedJob = WorkerFactory_->CreateFactory("restarted", CreateSyncStatusProfiler(), {}, {});
    auto restarted = restartedJob->GetClientOrThrow("api");
    EXPECT_TRUE(WaitFor(restarted->Throttle(1).WithTimeout(TDuration::Seconds(30))).IsOK());
    EXPECT_TRUE(WaitFor(failed->Throttle(1)).FindMatching(EErrorCode::ThrottlerConfigurationMismatch));
    EXPECT_THROW_WITH_SUBSTRING(failed->GetQueueTotalAmount(), "not configured");
    EXPECT_THROW(failed->Release(1), std::exception);
}

TEST_F(TDistributedThrottlerFactoryTest, AdaptiveJobsReportControlRpcRetries)
{
    auto spec = MakeSpec(100, EThrottlerMode::Adaptive);
    spec->Adaptive->HeartbeatPeriod = TDuration::MilliSeconds(50);
    spec->RetryingChannel->EnableExponentialRetryBackoffs = false;
    spec->RetryingChannel->RetryAttempts = 100;
    spec->RetryingChannel->RetryBackoffTime = TDuration::MilliSeconds(100);
    ReconfigureServer({{"api", spec}});
    WorkerFactory_->Reconfigure(MakeSpecs({{"api", spec}}));

    auto firstStatus = CreateSyncStatusProfiler();
    auto firstJob = WorkerFactory_->CreateFactory("first", firstStatus, {}, {});
    auto first = firstJob->GetClientOrThrow("api");
    ASSERT_TRUE(Server_->UnregisterService(Service_->GetRpcService()));
    auto pending = first->Throttle(1);
    auto hasRpcError = [] (const IStatusProfilerPtr& profiler) {
        auto status = profiler->GetStatus();
        auto* error = status.Errors.FindPtr("/api/control_rpc");
        return error && error->FindMatching(NRpc::EErrorCode::NoSuchService);
    };
    WaitForPredicate([&] {
        return hasRpcError(firstStatus);
    },
        "Handshake retry");
    EXPECT_FALSE(pending.IsSet());

    WaitFor(ServerInvoker_->Suspend())
        .ThrowOnError();
    Server_->RegisterService(Service_->GetRpcService());
    auto secondStatus = CreateSyncStatusProfiler();
    auto secondJob = WorkerFactory_->CreateFactory("second", secondStatus, {}, {});
    auto second = secondJob->GetClientOrThrow("api");
    WaitForPredicate([&] {
        return hasRpcError(secondStatus);
    },
        "New client during handshake retry");

    ServerInvoker_->Resume();
    WaitFor(pending.WithTimeout(TDuration::Seconds(5)))
        .ThrowOnError();
    auto recovered = [&] {
        return firstStatus->GetStatus().Errors.empty() && secondStatus->GetStatus().Errors.empty();
    };
    WaitForPredicate(recovered, "Jobs recovered after handshake");

    ASSERT_TRUE(Server_->UnregisterService(Service_->GetRpcService()));
    WaitForPredicate([&] {
        return hasRpcError(firstStatus) && hasRpcError(secondStatus);
    },
        "Heartbeat retry");
    second.Reset();
    secondJob.Reset();
    WaitForPredicate([&] {
        return secondStatus->GetStatus().Errors.empty();
    },
        "Detached client");
    Server_->RegisterService(Service_->GetRpcService());
    WaitForPredicate(recovered, "Job recovered after heartbeat");
}

TEST_F(TDistributedThrottlerFactoryTest, AdaptiveClientKeepsFinalRpcError)
{
    auto spec = MakeSpec(100, EThrottlerMode::Adaptive);
    spec->RetryingChannel->EnableExponentialRetryBackoffs = false;
    spec->RetryingChannel->RetryAttempts = 2;
    spec->RetryingChannel->RetryBackoffTime = TDuration::MilliSeconds(1);
    ReconfigureServer({{"api", spec}});
    auto factory = MakeFactory({{"api", spec}});
    auto client = factory->GetClientOrThrow("api");
    ASSERT_TRUE(Server_->UnregisterService(Service_->GetRpcService()));
    auto error = WaitFor(client->Throttle(1).WithTimeout(TDuration::Seconds(5)));
    EXPECT_TRUE(error.FindMatching(NRpc::EErrorCode::NoSuchService)) << ToString(error);

    Server_->RegisterService(Service_->GetRpcService());
    EXPECT_TRUE(WaitFor(client->Throttle(1)).FindMatching(NRpc::EErrorCode::NoSuchService));
    EXPECT_THROW(client->TryAcquire(1), std::exception);
    EXPECT_THROW(client->TryAcquireAvailable(1), std::exception);
    EXPECT_THROW(client->Acquire(1), std::exception);
    EXPECT_THROW(client->Release(1), std::exception);
    EXPECT_THROW(client->IsOverdraft(), std::exception);
    EXPECT_THROW(client->GetEstimatedOverdraftDuration(), std::exception);
}

TEST_F(TDistributedThrottlerFactoryTest, AdaptiveWorkerRejoinsAfterControllerLosesSession)
{
    auto spec = MakeSpec(100, EThrottlerMode::Adaptive);
    spec->Adaptive->HeartbeatPeriod = TDuration::MilliSeconds(50);
    spec->Adaptive->RateLeaseTimeout = TDuration::MilliSeconds(150);
    ReconfigureServer({{"api", spec}});
    auto factory = MakeFactory({{"api", spec}});
    auto client = factory->GetClientOrThrow("api");
    WaitFor(client->Throttle(1).WithTimeout(TDuration::Seconds(5)))
        .ThrowOnError();

    WaitFor(ServerInvoker_->Suspend())
        .ThrowOnError();
    AdaptiveController_->Reconfigure({});
    ReconfigureServer({{"api", spec}});
    WaitFor(TDelayedExecutor::MakeDelayed(spec->Adaptive->RateLeaseTimeout * 2))
        .ThrowOnError();
    auto pending = client->Throttle(1);
    EXPECT_FALSE(pending.IsSet());
    ServerInvoker_->Resume();
    EXPECT_TRUE(WaitFor(pending.WithTimeout(TDuration::Seconds(5))).IsOK());
}

TEST_F(TDistributedThrottlerFactoryTest, AdaptiveUsesSetPriorityAsTheReferenceForOtherWorkers)
{
    auto spec = MakeSpec(1000, EThrottlerMode::Adaptive);
    ReconfigureServer({{"api", spec}});
    WorkerFactory_->Reconfigure(MakeSpecs({{"api", spec}}));
    auto leader = WorkerFactory_->CreateFactoryForComputation("leader", CreateSyncStatusProfiler(), {}, {}, "stage");
    leader->SetPriority(220);
    WaitFor(leader->GetClientOrThrow("api")->Throttle(1).WithTimeout(TDuration::Seconds(5)))
        .ThrowOnError();

    // Only the first peer shares a computation with the leader.
    TPartitionSample peer{
        .ClientId = "peer",
        .ComputationId = "stage",
        .ClassId = DefaultQuotaClassId,
        .Priority = 100,
        .Active = true,
    };
    auto other = peer;
    other.ClientId = "other";
    other.ComputationId = "other_stage";
    auto reply = AdaptiveController_->Request({
            .ThrottlerId = "api",
            .WorkerId = "other_worker",
            .SessionId = AdaptiveController_->Handshake("api", "other_worker")
                .ValueOrThrow(),
            .Sequence = 1,
            .Samples = {peer, other},
                                              })
        .ValueOrThrow();
    EXPECT_NEAR(reply.ClientWeights.at("peer") / reply.ClientWeights.at("other"), 1.3, 1e-9);
}

TEST_F(TDistributedThrottlerFactoryTest, AdmitsWholeBatchAboveConfiguredRate)
{
    auto spec = MakeSpec(100, EThrottlerMode::Adaptive);
    ReconfigureServer({{"api", spec}});
    auto factory = MakeFactory({{"api", spec}});
    auto result = WaitFor(factory->GetClientOrThrow("api")->Throttle(101).WithTimeout(TDuration::Seconds(5)));
    EXPECT_TRUE(result.IsOK()) << ToString(result);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace
} // namespace NYT::NFlow::NDistributedThrottler
