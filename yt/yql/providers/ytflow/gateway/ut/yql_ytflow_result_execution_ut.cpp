#include <yt/yql/providers/ytflow/gateway/yql_ytflow_result_execution.h>

#include <yt/yt/client/unittests/mock/client.h>
#include <yt/yt/client/unittests/mock/transaction.h>

#include <yt/yt/core/actions/invoker_util.h>

#include <library/cpp/testing/gtest/gtest.h>


namespace NYql::NYtflow::NPrivate {

namespace {

using namespace NYT;
using namespace NYT::NApi;

using ::testing::_;
using ::testing::Return;

class TResultExecutionTest
    : public ::testing::Test
{
protected:
    const TCancelableContextPtr Context = New<TCancelableContext>();
    const TResultExecutionContextPtr Execution = New<TResultExecutionContext>(Context);
    const NYT::TIntrusivePtr<::testing::StrictMock<TMockClient>> Client =
        New<::testing::StrictMock<TMockClient>>();
    const NYT::TIntrusivePtr<::testing::StrictMock<TMockTransaction>> Transaction =
        New<::testing::StrictMock<TMockTransaction>>();

    void Start()
    {
        EXPECT_CALL(*Client, StartTransaction(NTransactionClient::ETransactionType::Master, _))
            .WillOnce(Return(MakeFuture<ITransactionPtr>(Transaction)));
        EXPECT_CALL(*Transaction, SubscribeAborted(_));
        EXPECT_TRUE(Execution->StartTransaction(Client, {}, GetSyncInvoker()).GetOrCrash().IsOK());
    }
};

TEST_F(TResultExecutionTest, ShutdownWaitsForLateTransactionAndAbort)
{
    auto transaction = NewPromise<ITransactionPtr>();
    EXPECT_CALL(*Client, StartTransaction(_, _)).WillOnce(Return(transaction.ToFuture()));
    auto started = Execution->StartTransaction(Client, {}, GetSyncInvoker());
    auto close = Execution->GetShutdownFuture();
    Execution->Shutdown();
    EXPECT_TRUE(Context->IsCanceled());
    EXPECT_FALSE(close.IsSet());
    auto aborted = NewPromise<void>();
    bool abortCalled = false;
    EXPECT_CALL(*Transaction, SubscribeAborted(_));
    EXPECT_CALL(*Transaction, Abort(_)).WillOnce([&] (const auto&) {
        abortCalled = true;
        return aborted.ToFuture();
    });
    transaction.Set(Transaction);
    EXPECT_TRUE(started.GetOrCrash().IsOK());
    EXPECT_TRUE(abortCalled);
    EXPECT_FALSE(close.IsSet());
    aborted.Set();
    EXPECT_TRUE(close.GetOrCrash().IsOK());
}

TEST_F(TResultExecutionTest, ExpectOneAbortAfterMultipleShutdown)
{
    Start();
    EXPECT_CALL(*Transaction, Abort(_)).WillOnce(Return(OKFuture));
    auto close = Execution->GetShutdownFuture();
    Execution->Shutdown();
    EXPECT_TRUE(close.IsSet());
    Execution->Shutdown();
    EXPECT_TRUE(Execution->GetShutdownFuture().IsSet());
    EXPECT_TRUE(close.GetOrCrash().IsOK());
}

TEST_F(TResultExecutionTest, StartTransactionAndShutdown)
{
    Start();
    EXPECT_FALSE(Context->IsCanceled());
    EXPECT_CALL(*Transaction, Abort(_)).WillOnce(Return(OKFuture));
    Execution->Shutdown();
    EXPECT_TRUE(Execution->GetShutdownFuture().GetOrCrash().IsOK());
}

TEST_F(TResultExecutionTest, ExternalAbortCancelsContext)
{
    TCallback<void(const TError&)> aborted;
    EXPECT_CALL(*Transaction, SubscribeAborted(_)).WillOnce(::testing::SaveArg<0>(&aborted));
    EXPECT_CALL(*Client, StartTransaction(_, _)).WillOnce(Return(MakeFuture<ITransactionPtr>(Transaction)));
    EXPECT_TRUE(Execution->StartTransaction(Client, {}, GetSyncInvoker()).GetOrCrash().IsOK());
    aborted(TError("transaction expired"));
    EXPECT_TRUE(Context->IsCanceled());
    EXPECT_CALL(*Transaction, Abort(_)).WillOnce(Return(OKFuture));
    Execution->Shutdown();
    EXPECT_TRUE(Execution->GetShutdownFuture().GetOrCrash().IsOK());
}

TEST_F(TResultExecutionTest, ShutdownWithoutTransactionCompletesImmediately)
{
    auto shutdown = Execution->GetShutdownFuture();
    EXPECT_FALSE(shutdown.IsSet());
    Execution->Shutdown();
    EXPECT_TRUE(Execution->GetShutdownFuture().GetOrCrash().IsOK());
    EXPECT_TRUE(shutdown.GetOrCrash().IsOK());
}

TEST_F(TResultExecutionTest, AbortFailureIsReturnedAndNotRetried)
{
    Start();
    EXPECT_CALL(*Transaction, Abort(_)).WillOnce(Return(MakeFuture<void>(TError("abort failed"))));
    Execution->Shutdown();
    EXPECT_EQ(Execution->GetShutdownFuture().GetOrCrash().GetMessage(), "abort failed");
    Execution->Shutdown();
    EXPECT_EQ(Execution->GetShutdownFuture().GetOrCrash().GetMessage(), "abort failed");
}

TEST_F(TResultExecutionTest, SynchronousAbortExceptionCompletesShutdown)
{
    Start();
    EXPECT_CALL(*Transaction, Abort(_)).WillOnce([] (const auto&) -> TFuture<void> {
        THROW_ERROR_EXCEPTION("abort exception");
    });
    auto closed = Execution->GetShutdownFuture();
    Execution->Shutdown();
    EXPECT_EQ(closed.GetOrCrash().GetMessage(), "abort exception");
}

TEST_F(TResultExecutionTest, CancelingStartFutureDoesNotLoseTransaction)
{
    auto transaction = NewPromise<ITransactionPtr>();
    EXPECT_CALL(*Client, StartTransaction(_, _)).WillOnce(Return(transaction.ToFuture()));
    auto started = Execution->StartTransaction(Client, {}, GetSyncInvoker());
    started.Cancel(TError("caller canceled"));
    EXPECT_FALSE(started.IsSet());
    EXPECT_FALSE(transaction.IsSet());
    EXPECT_CALL(*Transaction, SubscribeAborted(_));
    transaction.Set(Transaction);
    EXPECT_TRUE(started.GetOrCrash().IsOK());
    EXPECT_CALL(*Transaction, Abort(_)).WillOnce(Return(OKFuture));
    Execution->Shutdown();
    EXPECT_TRUE(Execution->GetShutdownFuture().GetOrCrash().IsOK());
}

TEST_F(TResultExecutionTest, ShutdownBeforeStartRejectsAcquisition)
{
    auto closed = Execution->GetShutdownFuture();
    Execution->Shutdown();
    auto started = Execution->StartTransaction(Client, {}, GetSyncInvoker());
    EXPECT_FALSE(started.GetOrCrash().IsOK());
    EXPECT_TRUE(closed.GetOrCrash().IsOK());
}

TEST_F(TResultExecutionTest, FailedAcquisitionDoesNotLeaveShutdownWaiting)
{
    auto transaction = NewPromise<ITransactionPtr>();
    EXPECT_CALL(*Client, StartTransaction(_, _)).WillOnce(Return(transaction.ToFuture()));
    auto started = Execution->StartTransaction(Client, {}, GetSyncInvoker());
    auto closed = Execution->GetShutdownFuture();
    Execution->Shutdown();
    transaction.Set(TError("start failed"));
    EXPECT_EQ(started.GetOrCrash().GetMessage(), "start failed");
    EXPECT_TRUE(closed.GetOrCrash().IsOK());
}

TEST_F(TResultExecutionTest, ShutdownFutureIsSameAfterTransactionStart)
{
    auto shutdown = Execution->GetShutdownFuture();
    EXPECT_FALSE(shutdown.IsSet());
    Start();
    EXPECT_FALSE(shutdown.IsSet());
    auto aborted = NewPromise<void>();
    EXPECT_CALL(*Transaction, Abort(_)).WillOnce(Return(aborted.ToFuture()));
    auto closed = Execution->GetShutdownFuture();
    Execution->Shutdown();
    EXPECT_FALSE(closed.IsSet());
    EXPECT_FALSE(shutdown.IsSet());
    aborted.Set(TError("abort failed"));
    EXPECT_EQ(closed.GetOrCrash().GetMessage(), "abort failed");
    EXPECT_EQ(shutdown.GetOrCrash().GetMessage(), "abort failed");
}

TEST_F(TResultExecutionTest, CancelingShutdownFutureDoesNotInterruptAbort)
{
    Start();
    auto aborted = NewPromise<void>();
    EXPECT_CALL(*Transaction, Abort(_)).WillOnce(Return(aborted.ToFuture()));
    auto shutdown = Execution->GetShutdownFuture();
    shutdown.Cancel(TError("caller canceled"));
    Execution->Shutdown();
    EXPECT_FALSE(shutdown.IsSet());
    shutdown.Cancel(TError("caller canceled"));
    Execution->Shutdown();
    EXPECT_FALSE(shutdown.IsSet());
    EXPECT_FALSE(aborted.IsSet());
    aborted.Set();
    EXPECT_TRUE(shutdown.GetOrCrash().IsOK());
}

} // anonymous namespace
} // namespace NYql::NYtflow::NPrivate
