#include <yt/yql/plugin/process/plugin_service.h>
#include <yt/yql/plugin/process/process.h>
#include <yt/yql/plugin/config.h>
#include <yt/yql/plugin/udf_meta.h>

#include <yt/yt/core/test_framework/framework.h>

#include <yt/yt/core/actions/bind.h>
#include <yt/yt/core/actions/cancelable_context.h>
#include <yt/yt/core/concurrency/action_queue.h>
#include <yt/yt/core/concurrency/scheduler_api.h>
#include <yt/yt/core/misc/finally.h>
#include <yt/yt/core/rpc/local_channel.h>
#include <yt/yt/core/rpc/local_server.h>
#include <yt/yt/core/rpc/server.h>
#include <yt/yt/core/ytree/convert.h>

#include <yt/yt/library/process/process.h>

namespace NYT::NYqlPlugin::NProcess {
namespace {

using namespace NConcurrency;
using namespace NRpc;
using namespace NYson;
using namespace NYTree;
using namespace testing;

////////////////////////////////////////////////////////////////////////////////

class TMockYqlPlugin
    : public IYqlPlugin
{
public:
    MOCK_METHOD(void, Start, (), (override));
    MOCK_METHOD(TClustersResult, GetUsedClusters,
        (TQueryId, TUserContext, TString, TYsonString, std::vector<TQueryFile>), (override));
    MOCK_METHOD(TClustersResult, GetClustersInfo, (TQueryId), (override));
    MOCK_METHOD(TQueryResult, Run,
        (TQueryId, TUserContext, TString, TYsonString, TString, TYsonString,
            std::vector<TQueryFile>, int, NYqlClient::EQueryType), (override));
    MOCK_METHOD(TQueryResult, GetProgress, (TQueryId, TProgressOptions), (override));
    MOCK_METHOD(TAbortResult, Abort, (TQueryId), (override));
    MOCK_METHOD(void, OnDynamicConfigChanged, (TYqlPluginDynamicConfigPtr), (override));
    MOCK_METHOD(void, OnUdfMetaChanged, (TUdfMetaPtr), (override));
    MOCK_METHOD(TGetDeclaredParametersInfoResult, GetDeclaredParametersInfo,
        (TQueryId, TUserContext, TString, TString, TYsonString, TYsonString), (override));
    MOCK_METHOD(void, RegisterQuery, (TQueryId, TYsonString), (override));
    MOCK_METHOD(void, UnregisterQuery, (TQueryId), (override));
};

// Models process termination without leaving a blocked OS subprocess in a test.
class TTestProcess
    : public TProcessBase
{
public:
    TTestProcess()
        : TProcessBase("unused")
    { }

    std::atomic<int> KillCount = 0;

    void Kill(int signal) override
    {
        EXPECT_EQ(SIGKILL, signal);
        ++KillCount;
        FinishedPromise_.TrySet(TError("Process killed"));
    }

    TFuture<void> GetFinishedFuture() const
    {
        return FinishedPromise_.ToFuture();
    }

    NNet::IConnectionWriterPtr GetStdInWriter() override
    {
        return {};
    }

    NNet::IConnectionReaderPtr GetStdOutReader() override
    {
        return {};
    }

    NNet::IConnectionReaderPtr GetStdErrReader() override
    {
        return {};
    }

private:
    void DoSpawn() override
    { }

    void CleanUpParent() override
    { }
};

class TProcessYqlCancellationTest
    : public Test
{
protected:
    const TQueryId QueryId_ = TQueryId::Create();
    const TActionQueuePtr ControlQueue_ = New<TActionQueue>("TestControl");
    const TActionQueuePtr ClientQueue_ = New<TActionQueue>("TestClient");
    const IServerPtr Server_ = CreateLocalServer();
    const TIntrusivePtr<TTestProcess> Process_ = New<TTestProcess>();
    const TPromise<void> AbortStarted_ = NewPromise<void>();
    const TPromise<void> ReleaseAbort_ = NewPromise<void>();
    TMockYqlPlugin* Plugin_ = nullptr;
    std::unique_ptr<TYqlPluginProxy> Proxy_;
    TYqlExecutorProcessPtr Executor_;

    void SetUp() override
    {
        auto plugin = std::make_unique<NiceMock<TMockYqlPlugin>>();
        Plugin_ = plugin.get();
        Server_->RegisterService(CreateYqlPluginService(ControlQueue_->GetInvoker(), std::move(plugin)));
        Server_->Start();
        Proxy_ = std::make_unique<TYqlPluginProxy>(CreateLocalChannel(Server_));
        Proxy_->SetDefaultTimeout(TDuration::Seconds(1));
        Executor_ = New<TYqlExecutorProcess>(
            0,
            0,
            *Proxy_,
            "unused",
            Process_,
            Process_->GetFinishedFuture(),
            TDuration::Seconds(10));
    }

    void TearDown() override
    {
        ReleaseAbort_.TrySet();
        WaitFor(Server_->Stop()).ThrowOnError();
    }

    TAbortResult Abort()
    {
        return WaitFor(BIND([executor = Executor_, queryId = QueryId_] {
            return executor->Abort(queryId);
        }).AsyncVia(ClientQueue_->GetInvoker()).Run()
            .WithTimeout(TDuration::Seconds(5))).ValueOrThrow();
    }

    TAbortResult BlockAbort()
    {
        AbortStarted_.TrySet();
        // Simulate provider shutdown blocking an OS thread, not a yielding fiber.
        ReleaseAbort_.ToFuture().BlockingWait();
        return {};
    }

    void Run()
    {
        auto result = WaitFor(BIND([executor = Executor_, queryId = QueryId_] {
            return executor->Run(
                queryId,
                TUserContext{},
                {},
                TYsonString(TString("{}")),
                "SELECT 1",
                TYsonString(TString("{}")),
                {},
                2,
                NYqlClient::EQueryType::Regular);
        }).AsyncVia(ClientQueue_->GetInvoker()).Run()
            .WithTimeout(TDuration::Seconds(5))).ValueOrThrow();
        EXPECT_FALSE(result.YsonError);
    }
};

TEST_F(TProcessYqlCancellationTest, BlockedAbortDoesNotBlockControlRequests)
{
    EXPECT_CALL(*Plugin_, Abort(QueryId_)).WillOnce([this](TQueryId) { return BlockAbort(); });

    auto abortRequest = Proxy_->AbortQuery();
    ToProto(abortRequest->mutable_query_id(), QueryId_);
    abortRequest->SetTimeout(TDuration::Seconds(5));
    auto abortFuture = abortRequest->Invoke();
    ASSERT_TRUE(AbortStarted_.ToFuture().BlockingWait(TDuration::Seconds(5)));

    auto progressRequest = Proxy_->GetQueryProgress();
    ToProto(progressRequest->mutable_query_id(), QueryId_);
    EXPECT_TRUE(WaitFor(progressRequest->Invoke()).IsOK());

    ReleaseAbort_.TrySet();
    EXPECT_TRUE(WaitFor(abortFuture).IsOK());
}

TEST_F(TProcessYqlCancellationTest, BlockedUnregisterDoesNotBlockControlRequests)
{
    EXPECT_CALL(*Plugin_, UnregisterQuery(QueryId_)).WillOnce([this](TQueryId) { BlockAbort(); });

    auto unregisterRequest = Proxy_->UnregisterQuery();
    ToProto(unregisterRequest->mutable_query_id(), QueryId_);
    unregisterRequest->SetTimeout(TDuration::Seconds(5));
    auto unregisterFuture = unregisterRequest->Invoke();
    ASSERT_TRUE(AbortStarted_.ToFuture().BlockingWait(TDuration::Seconds(5)));

    auto progressRequest = Proxy_->GetQueryProgress();
    ToProto(progressRequest->mutable_query_id(), QueryId_);
    EXPECT_TRUE(WaitFor(progressRequest->Invoke()).IsOK());

    ReleaseAbort_.TrySet();
    EXPECT_TRUE(WaitFor(unregisterFuture).IsOK());
}

TEST_F(TProcessYqlCancellationTest, AbortTimeoutTerminatesProcessBeforeRun)
{
    EXPECT_CALL(*Plugin_, Abort(QueryId_)).WillOnce([this](TQueryId) { return BlockAbort(); });
    EXPECT_FALSE(Executor_->ActiveQueryId());

    EXPECT_TRUE(Abort().YsonError);
    EXPECT_TRUE(AbortStarted_.ToFuture().IsSet());
    EXPECT_TRUE(Process_->GetFinishedFuture().IsSet());
    EXPECT_EQ(1, Process_->KillCount.load());

    // Cleanup racing with cancellation must neither send another AbortQuery nor
    // terminate/restart the same process a second time.
    Executor_->Stop();
    EXPECT_EQ(1, Process_->KillCount.load());
}

TEST_F(TProcessYqlCancellationTest, DeferredAbortErrorTerminatesProcess)
{
    auto error = ConvertToYsonString(TError("Query execution is not started")).ToString();
    EXPECT_CALL(*Plugin_, Abort(QueryId_)).WillOnce(Return(TAbortResult{.YsonError = error}));

    EXPECT_EQ(error, Abort().YsonError);
    EXPECT_EQ(1, Process_->KillCount.load());
}

TEST_F(TProcessYqlCancellationTest, CancelingAbortStillTerminatesProcess)
{
    EXPECT_CALL(*Plugin_, Abort(QueryId_)).WillOnce([this](TQueryId) { return BlockAbort(); });
    auto proxy = *Proxy_;
    proxy.SetDefaultTimeout(TDuration::Seconds(30));
    Executor_ = New<TYqlExecutorProcess>(
        0, 0, proxy, "unused", Process_, Process_->GetFinishedFuture(), TDuration::Seconds(10));

    auto context = New<TCancelableContext>();
    auto abortFuture = BIND([executor = Executor_, queryId = QueryId_] {
        return executor->Abort(queryId);
    }).AsyncVia(context->CreateInvoker(ClientQueue_->GetInvoker())).Run();
    ASSERT_TRUE(AbortStarted_.ToFuture().BlockingWait(TDuration::Seconds(5)));
    context->Cancel(TError("Abort caller canceled"));

    ASSERT_TRUE(Process_->GetFinishedFuture().BlockingWait(TDuration::Seconds(5)));
    EXPECT_EQ(1, Process_->KillCount.load());
    EXPECT_FALSE(WaitFor(abortFuture.WithTimeout(TDuration::Seconds(5))).IsOK());
}

TEST_F(TProcessYqlCancellationTest, AbortTimeoutReapsSubprocess)
{
    EXPECT_CALL(*Plugin_, Abort(QueryId_)).WillOnce([this](TQueryId) { return BlockAbort(); });

    auto child = New<TSimpleProcess>("/bin/sleep");
    child->AddArgument("60");
    auto finished = child->Spawn();
    auto stopChild = Finally([&] {
        child->Kill(SIGKILL);
    });
    Executor_ = New<TYqlExecutorProcess>(
        0, 0, *Proxy_, "unused", child, finished, TDuration::Seconds(10));

    EXPECT_TRUE(Abort().YsonError);
    ASSERT_TRUE(finished.BlockingWait(TDuration::Seconds(5)));
    EXPECT_FALSE(WaitFor(finished).IsOK());
    EXPECT_TRUE(child->IsFinished());
}

TEST_F(TProcessYqlCancellationTest, GracefulAbortAlsoRetiresProcess)
{
    EXPECT_CALL(*Plugin_, Abort(QueryId_)).WillOnce(Return(TAbortResult{}));

    EXPECT_FALSE(Abort().YsonError);
    EXPECT_EQ(1, Process_->KillCount.load());
}

TEST_F(TProcessYqlCancellationTest, StopDoesNotSendGracefulAbort)
{
    Run();
    EXPECT_TRUE(Executor_->ActiveQueryId());
    EXPECT_CALL(*Plugin_, Abort(_)).Times(0);

    Executor_->Stop();
    Executor_->Stop();
    EXPECT_EQ(1, Process_->KillCount.load());
}

////////////////////////////////////////////////////////////////////////////////

} // namespace
} // namespace NYT::NYqlPlugin::NProcess
