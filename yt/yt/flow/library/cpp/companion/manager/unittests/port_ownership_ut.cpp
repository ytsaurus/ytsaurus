#include <yt/yt/core/test_framework/framework.h>

#include <yt/yt/flow/library/cpp/common/spec.h>
#include <yt/yt/flow/library/cpp/companion/client/batch_callbacks.h>
#include <yt/yt/flow/library/cpp/companion/client/companion_model.h>
#include <yt/yt/flow/library/cpp/companion/client/companion_singleton_state.h>
#include <yt/yt/flow/library/cpp/companion/client/config.h>
#include <yt/yt/flow/library/cpp/companion/manager/companion_manager.h>
#include <yt/yt/flow/library/cpp/companion/manager/process_manager_base.h>
#include <yt/yt/flow/library/cpp/distributed_throttler/factory.h>
#include <yt/yt/flow/library/cpp/distributed_throttler/service_proxy.h>
#include <yt/yt/flow/library/cpp/misc/testing/env_guard.h>
#include <yt/yt/flow/library/cpp/status_profiler/status_profiler.h>

#include <yt/yt/core/actions/bind.h>

#include <yt/yt/core/concurrency/action_queue.h>
#include <yt/yt/core/concurrency/scheduler.h>

#include <yt/yt/core/misc/finally.h>
#include <yt/yt/core/misc/guid.h>
#include <yt/yt/core/misc/protobuf_helpers.h>

#include <yt/yt/core/rpc/local_channel.h>
#include <yt/yt/core/rpc/local_server.h>
#include <yt/yt/core/rpc/server.h>
#include <yt/yt/core/rpc/service_detail.h>

#include <yt/yt/core/ytree/convert.h>
#include <yt/yt/core/ytree/fluent.h>

#include <yt/yt/library/process/process.h>

#include <library/cpp/testing/common/network.h>

#include <util/folder/tempdir.h>
#include <util/stream/file.h>
#include <util/system/env.h>
#include <util/system/fs.h>

#include <limits>

namespace NYT::NFlow::NCompanion {
namespace {

using namespace NConcurrency;

////////////////////////////////////////////////////////////////////////////////

DECLARE_REFCOUNTED_CLASS(TPendingExitProcess);

class TPendingExitProcess
    : public TProcessBase
{
public:
    TPendingExitProcess()
        : TProcessBase("/bin/true")
    { }

    void Finish()
    {
        Finished_ = true;
        FinishedPromise_.Set();
    }

    void Kill(int /*signal*/) override
    { }

    NNet::IConnectionWriterPtr GetStdInWriter() override
    {
        return nullptr;
    }

    NNet::IConnectionReaderPtr GetStdOutReader() override
    {
        return nullptr;
    }

    NNet::IConnectionReaderPtr GetStdErrReader() override
    {
        return nullptr;
    }

private:
    void DoSpawn() override
    {
        Started_ = true;
    }

    void CleanUpParent() override
    { }
};

DEFINE_REFCOUNTED_TYPE(TPendingExitProcess);

////////////////////////////////////////////////////////////////////////////////

class TPortTestProcessManager
    : public TProcessManagerBase
{
public:
    TPortTestProcessManager(
        IInvokerPtr invoker,
        bool fail,
        TCompanionExecutionConfigPtr companionConfig,
        const std::shared_ptr<TTempDir>& socketDirectory,
        TPendingExitProcessPtr pendingExitProcess)
        : TProcessManagerBase(
            invoker,
            nullptr,
            {},
            TDuration::Seconds(1),
            TDuration::Hours(1),
            TDuration::Hours(1),
            TDuration::Hours(1),
            {},
            {},
            CreateSyncStatusProfiler(),
            std::move(companionConfig),
            socketDirectory)
        , Fail_(fail)
        , PendingExitProcess_(std::move(pendingExitProcess))
    { }

    TIntrusivePtr<TProcessBase> Process;

protected:
    void ValidateParameters() const override
    {
        if (Fail_) {
            THROW_ERROR_EXCEPTION("Test startup failure");
        }
    }

    TIntrusivePtr<TProcessBase> CreateProcessIncarnation(const TCompanionExecutionConfigPtr&) override
    {
        if (PendingExitProcess_) {
            Process = PendingExitProcess_;
            return Process;
        }
        auto process = New<TSimpleProcess>("/bin/sleep");
        process->AddArgument("60");
        Process = process;
        return process;
    }

    TFuture<void> HealthCheck() override
    {
        return OKFuture;
    }

private:
    const bool Fail_;
    const TPendingExitProcessPtr PendingExitProcess_;
};

class TPortTestManager
    : public TCompanionManager
{
public:
    TPortTestManager(
        TResourceContextPtr context,
        TDynamicResourceContextPtr dynamic,
        bool fail,
        TPendingExitProcessPtr pendingExitProcess)
        : TCompanionManager(std::move(context), std::move(dynamic))
        , Fail_(fail)
        , PendingExitProcess_(std::move(pendingExitProcess))
    { }

    TFsPath GetSocketDirectory() const
    {
        return SocketDirectory_->Path();
    }

    TIntrusivePtr<TPortTestProcessManager> ProcessManager;

protected:
    TProcessManagerBasePtr CreateProcessManager() override
    {
        ProcessManager = New<TPortTestProcessManager>(
            GetContext()->Invoker,
            Fail_,
            CompanionConfig_,
            SocketDirectory_,
            PendingExitProcess_);
        return ProcessManager;
    }

private:
    const bool Fail_;
    const TPendingExitProcessPtr PendingExitProcess_;
};

class TCompanionPortOwnershipTest
    : public ::testing::Test
{
protected:
    const ::NTesting::TPortHolder Port_ = ::NTesting::GetFreePort();
    const TActionQueuePtr Queue_ = New<TActionQueue>("PortOwnerTest");

    void SetUp() override
    {
        PreviousConfig_ = GetCompanionExecutionConfig();
        auto config = New<TCompanionExecutionConfig>();
        config->Port = static_cast<int>(Port_);
        SetCompanionExecutionConfig(config);
    }

    void TearDown() override
    {
        SetCompanionExecutionConfig(PreviousConfig_);
    }

    TIntrusivePtr<TPortTestManager> MakeManager(
        bool fail = false,
        TPendingExitProcessPtr pendingExitProcess = {},
        bool useUnixDomainSocket = true)
    {
        auto context = New<TResourceContext>();
        context->ResourceId = "companion";
        context->ResourceInstanceId = TResourceInstanceId(TGuid::Create());
        context->ResourceSpec = New<TResourceSpec>();
        context->ResourceSpec->ResourceClassName = "NYT::NFlow::NCompanion::TCompanionManager";
        if (pendingExitProcess) {
            context->ResourceSpec->Parameters = NYTree::BuildYsonNodeFluently()
                .BeginMap()
                .Item("transport")
                .Value(ECompanionTransport::YTRpc)
                .Item("use_unix_domain_socket")
                .Value(useUnixDomainSocket)
                .EndMap()
                ->AsMap();
        }
        context->Invoker = Queue_->GetInvoker();
        context->StatusProfiler = CreateSyncStatusProfiler();
        auto dynamic = New<TDynamicResourceContext>();
        dynamic->DynamicResourceSpec = New<TDynamicResourceSpec>();
        return New<TPortTestManager>(context, dynamic, fail, std::move(pendingExitProcess));
    }

    static void DestroyManager(TIntrusivePtr<TPortTestManager>& manager)
    {
        auto destroyed = manager->GetDestroyedFuture();
        manager.Reset();
        WaitFor(destroyed.WithTimeout(TDuration::Seconds(5))).ThrowOnError();
    }

private:
    TCompanionExecutionConfigPtr PreviousConfig_;
};

TEST_W(TCompanionPortOwnershipTest, SequentialLoadsReusePendingAndSuccessfulStartup)
{
    auto manager = MakeManager();
    WaitFor(BIND([&] {
        auto started = manager->Load({});
        EXPECT_EQ(started, manager->Load({}));
        auto onSessionFinished = BIND([] (const std::string&) {
        });
        manager->SubscribeSessionFinished(onSessionFinished);
        EXPECT_TRUE(manager->GetSessionId().empty());
        manager->UnsubscribeSessionFinished(onSessionFinished);
        return started;
    })
            .AsyncVia(Queue_->GetInvoker())
            .Run())
        .ThrowOnError();

    auto session = manager->GetSessionId();
    EXPECT_FALSE(session.empty());
    WaitFor(manager->Load({})).ThrowOnError();
    EXPECT_EQ(session, manager->GetSessionId());
}

TEST_W(TCompanionPortOwnershipTest, RejectedManagerPreservesOwnerAndCanRetryAfterRelease)
{
    // Record port cleanup attempts, including probes that find no process.
    TTempDir directory;
    auto lsof = directory.Path() / "lsof";
    auto probes = directory.Path() / "probes";
    {
        TFileOutput script(lsof.GetPath());
        script << "#!/bin/sh\nprintf '%s\\n' \"$1\" >> \"${0%/*}/probes\"\n";
        script.Finish();
    }
    ASSERT_TRUE(NFs::SetExecutable(lsof.GetPath(), true));
    NTesting::TEnvGuard pathGuard("PATH", Format("%v:%v", directory.Name(), GetEnv("PATH")));

    auto owner = MakeManager();
    WaitFor(owner->Load({})).ThrowOnError();
    auto process = owner->ProcessManager->Process;
    WaitForPredicate([&] {
        return process->IsStarted();
    });
    auto expectedProbe = Format("-ti:%v\n", static_cast<int>(Port_));
    ASSERT_TRUE(probes.Exists());
    ASSERT_EQ(expectedProbe, TUnbufferedFileInput(probes.GetPath()).ReadAll());

    auto duplicate = MakeManager();
    EXPECT_THROW_WITH_SUBSTRING(WaitFor(duplicate->Load({})).ThrowOnError(), "Another loaded companion manager");
    DestroyManager(duplicate);

    auto replacement = MakeManager();
    EXPECT_THROW_WITH_SUBSTRING(WaitFor(replacement->Load({})).ThrowOnError(), "Another loaded companion manager");
    EXPECT_FALSE(replacement->ProcessManager->Process);
    EXPECT_EQ(expectedProbe, TUnbufferedFileInput(probes.GetPath()).ReadAll());
    EXPECT_FALSE(process->IsFinished());

    DestroyManager(owner);
    WaitForPredicate([&] {
        return process->IsFinished();
    });
    WaitFor(replacement->Load({})).ThrowOnError();
    EXPECT_TRUE(replacement->ProcessManager->Process);
    EXPECT_EQ(expectedProbe + expectedProbe, TUnbufferedFileInput(probes.GetPath()).ReadAll());
}

TEST_W(TCompanionPortOwnershipTest, StartupFailureReleasesPort)
{
    auto replacement = MakeManager();
    auto failed = MakeManager(/*fail*/ true);
    EXPECT_THROW_WITH_SUBSTRING(WaitFor(failed->Load({})).ThrowOnError(), "Test startup failure");
    WaitFor(replacement->Load({})).ThrowOnError();
    EXPECT_TRUE(replacement->ProcessManager->Process);
}

TEST_W(TCompanionPortOwnershipTest, ReplacementWaitsForPreviousSocketOwnerToExit)
{
    auto process = New<TPendingExitProcess>();
    auto replacementProcess = New<TPendingExitProcess>();
    auto owner = MakeManager(/*fail*/ false, process);
    auto replacement = MakeManager(/*fail*/ false, replacementProcess);
    WaitFor(owner->Load({}))
        .ThrowOnError();
    auto socketDirectory = owner->GetSocketDirectory();

    EXPECT_THROW_WITH_SUBSTRING(
        WaitFor(replacement->Load({}))
            .ThrowOnError(),
        "Another loaded companion manager");

    DestroyManager(owner);
    EXPECT_TRUE(socketDirectory.Exists());

    auto load = replacement->Load({});
    WaitFor(BIND([] {
    }).AsyncVia(Queue_->GetInvoker())
            .Run())
        .ThrowOnError();
    EXPECT_FALSE(load.IsSet());
    EXPECT_FALSE(replacementProcess->IsStarted());

    process->Finish();
    WaitFor(load.WithTimeout(TDuration::Seconds(5)))
        .ThrowOnError();
    EXPECT_TRUE(replacementProcess->IsStarted());
    EXPECT_FALSE(socketDirectory.Exists());

    DestroyManager(replacement);
    replacementProcess->Finish();
}

TEST_W(TCompanionPortOwnershipTest, CanceledSocketReplacementReleasesItsWaitForTcpOwner)
{
    auto process = New<TPendingExitProcess>();
    auto finishProcess = Finally([&] {
        if (!process->IsFinished()) {
            process->Finish();
        }
    });
    auto owner = MakeManager(/*fail*/ false, process, /*useUnixDomainSocket*/ false);
    WaitFor(owner->Load({}))
        .ThrowOnError();
    DestroyManager(owner);

    auto canceledProcess = New<TPendingExitProcess>();
    auto canceled = MakeManager(/*fail*/ false, canceledProcess);
    auto canceledLoad = canceled->Load({});
    WaitFor(BIND([] {
    })
            .AsyncVia(Queue_->GetInvoker())
            .Run())
        .ThrowOnError();
    ASSERT_FALSE(canceledLoad.IsSet());
    ASSERT_TRUE(canceledLoad.Cancel(TError("Cancel replacement before the TCP owner exits")));
    DestroyManager(canceled);
    EXPECT_FALSE(canceledProcess->IsStarted());
    EXPECT_FALSE(process->IsFinished());

    auto replacementProcess = New<TPendingExitProcess>();
    auto replacement = MakeManager(/*fail*/ false, replacementProcess);
    auto load = replacement->Load({});
    WaitFor(BIND([] {
    })
            .AsyncVia(Queue_->GetInvoker())
            .Run())
        .ThrowOnError();
    EXPECT_FALSE(load.IsSet());
    EXPECT_FALSE(replacementProcess->IsStarted());

    process->Finish();
    WaitFor(load.WithTimeout(TDuration::Seconds(5)))
        .ThrowOnError();
    EXPECT_TRUE(replacementProcess->IsStarted());
    DestroyManager(replacement);
    replacementProcess->Finish();
}

////////////////////////////////////////////////////////////////////////////////

using namespace NProto::NCompanion;

// Grant prefetch requests immediately and keep adaptive requests pending.
class TQuotaController
    : public NRpc::TServiceBase
{
public:
    std::atomic<i64> Granted = 0;

    explicit TQuotaController(IInvokerPtr invoker)
        : TServiceBase(std::move(invoker), NDistributedThrottler::TDistributedThrottlerServiceProxy::GetDescriptor(), NLogging::TLogger("TestController"))
    {
        RegisterMethod(RPC_SERVICE_METHOD_DESC(RequestQuota));
        RegisterMethod(RPC_SERVICE_METHOD_DESC(AdaptiveHandshake));
        RegisterMethod(RPC_SERVICE_METHOD_DESC(AdaptiveHeartbeat));
    }

private:
    DECLARE_RPC_SERVICE_METHOD(NDistributedThrottler::NProto, RequestQuota)
    {
        EXPECT_EQ(request->client_id(), "client");
        EXPECT_EQ(request->quota_class_id(), "vip");
        EXPECT_EQ(request->timestamp(), 42u);
        Granted += request->amount();
        context->Reply();
    }

    DECLARE_RPC_SERVICE_METHOD(NDistributedThrottler::NProto, AdaptiveHandshake)
    {
        response->set_session_id("session");
        context->Reply();
    }

    DECLARE_RPC_SERVICE_METHOD(NDistributedThrottler::NProto, AdaptiveHeartbeat)
    {
        response->set_rate(0);
        response->set_lease_timeout(NYT::ToProto(TDuration::Minutes(1)));
        context->Reply();
    }
};

class TCompanionThrottlerTest
    : public TCompanionPortOwnershipTest
{
protected:
    const TJobId JobId_ = TJobId(TGuid::Create());
    const TPendingExitProcessPtr Process_ = New<TPendingExitProcess>();
    const NRpc::IServerPtr Server_ = NRpc::CreateLocalServer();
    const TIntrusivePtr<TQuotaController> Controller_ = New<TQuotaController>(Queue_->GetInvoker());
    TIntrusivePtr<TPortTestManager> Manager_;
    NDistributedThrottler::IWorkerThrottlerFactoryPtr Worker_;
    NDistributedThrottler::IJobThrottlerFactoryPtr Factory_;
    ICompanionClientPtr Client_;
    TCompanionThrottlerAttempt Attempt_;

    void Start(EThrottlerMode mode)
    {
        Manager_ = MakeManager(/*fail*/ false, Process_);
        WaitFor(Manager_->Load({}).WithTimeout(TDuration::Seconds(5)))
            .ThrowOnError();
        Server_->RegisterService(Controller_);
        Server_->Start();
        Worker_ = NDistributedThrottler::CreateWorkerThrottlerFactory({}, NRpc::CreateLocalChannel(Server_));
        Configure(mode);
        Factory_ = Worker_->CreateFactory("client", CreateSyncStatusProfiler(), {}, {});
        Factory_->SetQuotaClasses({{"api", "vip"}});
        Factory_->SetPriority(42);
        Client_ = Manager_->CreateCompanionClient(CreateSyncStatusProfiler(), {});
        Manager_->RegisterLiveJob(JobId_, Client_);
        Open();
    }

    void TearDown() override
    {
        if (Attempt_.Close) {
            Attempt_.Close();
        }
        if (Manager_ && Manager_->ProcessManager) {
            Manager_->ProcessManager->Shutdown();
            if (Process_->IsStarted() && !Process_->IsFinished()) {
                Process_->Finish();
            }
        }
        YT_UNUSED_FUTURE(Server_->Stop());
        TCompanionPortOwnershipTest::TearDown();
    }

    void Configure(EThrottlerMode mode, TDuration timeout = TDuration::Minutes(5))
    {
        auto spec = New<TDynamicThrottlerSpec>();
        spec->Limit = 1;
        spec->Mode = mode;
        spec->RequestPeriod = TDuration::MilliSeconds(100);
        spec->ThrottleTimeout = timeout;
        Worker_->Reconfigure({{TThrottlerId("api"), spec}});
    }

    void Open(TInstant deadline = TInstant::Now() + TDuration::Minutes(1))
    {
        Attempt_ = Manager_->OpenThrottlerAttempt(JobId_, Client_, Factory_, deadline);
        EXPECT_EQ(Attempt_.Factory, Factory_);
    }

    static TReqExecuteThrottler MakeRequest(EThrottlerOperation operation, std::optional<i64> amount = {})
    {
        TReqExecuteThrottler request;
        request.set_throttler_id("api");
        request.set_operation(operation);
        if (amount) {
            request.set_amount(*amount);
        }
        return request;
    }

    auto Call(EThrottlerOperation operation, std::optional<i64> amount = {})
    {
        return WaitFor(ExecuteThrottler(Attempt_, MakeRequest(operation, amount)).WithTimeout(TDuration::Seconds(5)))
            .ValueOrThrow();
    }

    void WaitForQueue(i64 amount)
    {
        auto handle = Factory_->GetClientOrThrow("api");
        WaitForPredicate([&] {
            return handle->GetQueueTotalAmount() == amount;
        },
            TWaitForPredicateOptions{
                .IterationCount = 250,
                .Period = TDuration::MilliSeconds(10),
                .Message = Format("Expected job queue amount %v", amount),
            });
    }
};

TEST_W(TCompanionThrottlerTest, JobCreditClassAndLiveReconfiguration)
{
    Start(EThrottlerMode::Prefetching);
    auto handle = Factory_->GetClientOrThrow("api");
    auto other = Worker_->CreateFactory("other", CreateSyncStatusProfiler(), {}, {})->GetClientOrThrow("api");
    EXPECT_TRUE(Call(TO_LOOKUP).bool_result());
    WaitFor(handle->Throttle(3).WithTimeout(TDuration::Seconds(5)))
        .ThrowOnError();
    Call(TO_THROTTLE, 7);
    EXPECT_EQ(Controller_->Granted.load(), 10);
    handle->Release(9);
    EXPECT_TRUE(Call(TO_TRY_ACQUIRE, 4).bool_result());
    EXPECT_EQ(handle->GetAvailable(), 5);
    EXPECT_EQ(Call(TO_TRY_ACQUIRE_AVAILABLE, 6).amount(), 5);
    EXPECT_EQ(other->GetAvailable(), 0);
    Call(TO_RELEASE, 11);
    EXPECT_EQ(handle->GetAvailable(), 11);
    EXPECT_TRUE(handle->TryAcquire(11));
    EXPECT_EQ(Call(TO_GET_AVAILABLE).amount(), 0);

    Attempt_.Close();
    Configure(EThrottlerMode::Adaptive);
    Open();
    Call(TO_ACQUIRE, 3);
    EXPECT_EQ(handle->GetAvailable(), -3);
    EXPECT_EQ(Call(TO_GET_AVAILABLE).amount(), -3);
    EXPECT_TRUE(Call(TO_IS_OVERDRAFT).bool_result());
    EXPECT_EQ(Call(TO_GET_ESTIMATED_OVERDRAFT_DURATION).duration_us(), TDuration::Max().MicroSeconds());
    handle->Release(3);
    EXPECT_EQ(Call(TO_GET_AVAILABLE).amount(), 0);
    Worker_->Reconfigure({});
    EXPECT_FALSE(Call(TO_LOOKUP).bool_result());
    auto missingOrError = WaitFor(ExecuteThrottler(Attempt_, MakeRequest(TO_GET_AVAILABLE)));
    EXPECT_THROW_WITH_SUBSTRING(missingOrError.ThrowOnError(), "not configured");
    Configure(EThrottlerMode::Prefetching);
    EXPECT_TRUE(Call(TO_LOOKUP).bool_result());
    Call(TO_RELEASE, 2);
    EXPECT_EQ(handle->GetAvailable(), 2);
}

TEST_W(TCompanionThrottlerTest, RejectsOverflowingAmountsWithoutChangingCredit)
{
    Start(EThrottlerMode::Prefetching);
    constexpr i64 MaxAmount = std::numeric_limits<ui32>::max();
    auto checkInvalidAmounts = [&] {
        for (auto op : {TO_THROTTLE, TO_ACQUIRE, TO_TRY_ACQUIRE, TO_TRY_ACQUIRE_AVAILABLE, TO_RELEASE}) {
            EXPECT_THROW_WITH_SUBSTRING(Call(op, -1), "non-negative");
            EXPECT_THROW_WITH_SUBSTRING(Call(op, MaxAmount + 1), "amount");
            EXPECT_THROW_WITH_SUBSTRING(Call(op, std::numeric_limits<i64>::max()), "amount");
        }
    };

    // At zero credit, #Acquire() would also request one unit of prefetch.
    checkInvalidAmounts();
    EXPECT_EQ(Call(TO_GET_AVAILABLE).amount(), 0);
    Call(TO_RELEASE, 1);
    EXPECT_THROW_WITH_SUBSTRING(Call(TO_RELEASE, std::numeric_limits<i64>::max()), "amount");
    EXPECT_EQ(Call(TO_GET_AVAILABLE).amount(), 1);
    EXPECT_EQ(Controller_->Granted.load(), 0);

    Call(TO_ACQUIRE, 1);
    Call(TO_THROTTLE, 2);
    EXPECT_EQ(Controller_->Granted.load(), 2);

    Configure(EThrottlerMode::Adaptive);
    checkInvalidAmounts();
    EXPECT_EQ(Call(TO_GET_QUEUE_TOTAL_AMOUNT).amount(), 0);
    Call(TO_ACQUIRE, 1);
    Call(TO_RELEASE, 1);
    EXPECT_EQ(Call(TO_GET_AVAILABLE).amount(), 0);
}

TEST_W(TCompanionThrottlerTest, ChecksAccumulatedCreditAndDebt)
{
    Start(EThrottlerMode::Prefetching);
    constexpr i64 MaxAmount = std::numeric_limits<ui32>::max();
    constexpr auto MaxBalance = std::numeric_limits<i64>::max() / 2;
    auto handle = Factory_->GetClientOrThrow("api");

    // Seed the shared balance so two maximum-size RPCs reach the exact boundary.
    handle->Release(MaxBalance - 2 * MaxAmount);
    Call(TO_RELEASE, MaxAmount);
    Call(TO_RELEASE, MaxAmount);
    EXPECT_THROW_WITH_SUBSTRING(Call(TO_RELEASE, 1), "balance headroom");
    Call(TO_RELEASE, 0);
    EXPECT_EQ(Call(TO_GET_AVAILABLE).amount(), MaxBalance);
    EXPECT_TRUE(Call(TO_TRY_ACQUIRE, MaxAmount).bool_result());
    EXPECT_EQ(Call(TO_TRY_ACQUIRE_AVAILABLE, MaxAmount).amount(), MaxAmount);
    Call(TO_THROTTLE, MaxAmount);
    Call(TO_ACQUIRE, MaxAmount);
    EXPECT_EQ(handle->GetAvailable(), MaxBalance - 4 * MaxAmount);
    EXPECT_EQ(Controller_->Granted.load(), 0);

    Configure(EThrottlerMode::Adaptive);
    handle->Acquire(MaxBalance - 2 * MaxAmount);
    Call(TO_ACQUIRE, MaxAmount);
    Call(TO_ACQUIRE, MaxAmount);
    for (auto op : {TO_THROTTLE, TO_ACQUIRE, TO_TRY_ACQUIRE, TO_TRY_ACQUIRE_AVAILABLE}) {
        EXPECT_THROW_WITH_SUBSTRING(Call(op, 1), "balance headroom");
        Call(op, 0);
    }
    EXPECT_EQ(Call(TO_GET_AVAILABLE).amount(), -MaxBalance);
    EXPECT_EQ(Call(TO_GET_QUEUE_TOTAL_AMOUNT).amount(), 0);
    Call(TO_RELEASE, MaxAmount);
    EXPECT_EQ(handle->GetAvailable(), -MaxBalance + MaxAmount);
}

TEST_W(TCompanionThrottlerTest, RejectsInvalidAndStaleRequests)
{
    Start(EThrottlerMode::Prefetching);
    for (auto op : {TO_THROTTLE, TO_ACQUIRE, TO_TRY_ACQUIRE, TO_TRY_ACQUIRE_AVAILABLE, TO_RELEASE}) {
        EXPECT_THROW_WITH_SUBSTRING(Call(op), "non-negative");
    }
    EXPECT_THROW_WITH_SUBSTRING(Call(TO_LOOKUP, 1), "non-negative");

    auto incomplete = MakeRequest(TO_LOOKUP);
    incomplete.clear_operation();
    auto incompleteOrError = WaitFor(ExecuteThrottler(Attempt_, incomplete));
    EXPECT_THROW_WITH_SUBSTRING(incompleteOrError.ThrowOnError(), "missing required fields");
    auto oversized = MakeRequest(TO_RELEASE, 1);
    oversized.set_throttler_id(std::string(MaxThrottlerIdSize + 1, 'a'));
    auto oversizedOrError = WaitFor(ExecuteThrottler(Attempt_, oversized));
    EXPECT_THROW_WITH_SUBSTRING(oversizedOrError.ThrowOnError(), "too long");

    auto otherJobId = TJobId(TGuid::Create());
    auto otherClient = Manager_->CreateCompanionClient(CreateSyncStatusProfiler(), {});
    auto otherFactory = Worker_->CreateFactory("other", CreateSyncStatusProfiler(), {}, {});
    Manager_->RegisterLiveJob(otherJobId, otherClient);
    auto other = Manager_->OpenThrottlerAttempt(otherJobId, otherClient, otherFactory, TInstant::Now() + TDuration::Minutes(1));
    auto release = MakeRequest(TO_RELEASE, 1);
    WaitFor(ExecuteThrottler(other, release))
        .ThrowOnError();
    EXPECT_EQ(otherFactory->GetClientOrThrow("api")->GetAvailable(), 1);
    other.Close();

    auto previous = Attempt_;
    Attempt_.Close();
    Open();
    EXPECT_NE(Attempt_.Cancellation, previous.Cancellation);
    previous.Close();
    auto staleOrError = WaitFor(ExecuteThrottler(previous, release));
    EXPECT_THROW_WITH_SUBSTRING(staleOrError.ThrowOnError(), "Invalid or expired");
    EXPECT_EQ(Call(TO_GET_AVAILABLE).amount(), 0);
    Attempt_.Close();
    Open(TInstant::Now());
    EXPECT_THROW_WITH_SUBSTRING(Call(TO_RELEASE, 1), "Invalid or expired");
}

TEST_W(TCompanionThrottlerTest, CancellationReplacementRemovalAndSessionExit)
{
    Start(EThrottlerMode::Adaptive);
    auto startPending = [&] {
        auto futureThrottle = ExecuteThrottler(Attempt_, MakeRequest(TO_THROTTLE, 7));
        WaitForQueue(7);
        EXPECT_FALSE(futureThrottle.IsSet());
        EXPECT_EQ(Call(TO_GET_QUEUE_TOTAL_AMOUNT).amount(), 7);
        return futureThrottle;
    };
    auto expectCanceled = [&] (const auto& futureThrottle) {
        auto responseOrError = WaitFor(futureThrottle.WithTimeout(TDuration::Seconds(3)));
        EXPECT_THROW_WITH_SUBSTRING(responseOrError.ThrowOnError(), "batch attempt ended");
        WaitForQueue(0);
        EXPECT_THROW_WITH_SUBSTRING(Call(TO_LOOKUP), "Invalid or expired");
    };
    auto futureThrottle = startPending();
    futureThrottle.Cancel(TError("Caller canceled"));
    WaitForQueue(0);

    futureThrottle = startPending();
    Attempt_.Close();
    expectCanceled(futureThrottle);
    Open();
    futureThrottle = startPending();
    auto oldClient = std::exchange(Client_, Manager_->CreateCompanionClient(CreateSyncStatusProfiler(), {}));
    Manager_->RegisterLiveJob(JobId_, Client_);
    expectCanceled(futureThrottle);
    EXPECT_THROW_WITH_SUBSTRING(Manager_->OpenThrottlerAttempt(JobId_, oldClient, Factory_, TInstant::Max()), "no longer live");
    Open();
    Manager_->UnregisterLiveJob(JobId_, oldClient);
    futureThrottle = startPending();
    Manager_->UnregisterLiveJob(JobId_, Client_);
    expectCanceled(futureThrottle);

    Manager_->RegisterLiveJob(JobId_, Client_);
    Open();
    futureThrottle = startPending();
    Manager_->ProcessManager->Shutdown();
    Process_->Finish();
    expectCanceled(futureThrottle);
    EXPECT_THROW_WITH_SUBSTRING(Open(), "session is not running");
}

TEST_W(TCompanionThrottlerTest, ThrottleTimeoutAndBatchDeadline)
{
    Start(EThrottlerMode::Adaptive);
    Configure(EThrottlerMode::Adaptive, TDuration::MilliSeconds(50));
    EXPECT_THROW_WITH_SUBSTRING(Call(TO_THROTTLE, 1), "Error waiting for distributed throttler");
    WaitForQueue(0);
    Attempt_.Close();
    Configure(EThrottlerMode::Adaptive);
    Open(TInstant::Now() + TDuration::Seconds(1));
    auto futureThrottle = ExecuteThrottler(Attempt_, MakeRequest(TO_THROTTLE, 3));
    WaitForQueue(3);
    EXPECT_TRUE(WaitFor(futureThrottle.WithTimeout(TDuration::Seconds(3))).FindMatching(NYT::EErrorCode::Timeout));
    WaitForQueue(0);
    EXPECT_THROW_WITH_SUBSTRING(Call(TO_LOOKUP), "Invalid or expired");
}

////////////////////////////////////////////////////////////////////////////////

} // namespace
} // namespace NYT::NFlow::NCompanion
