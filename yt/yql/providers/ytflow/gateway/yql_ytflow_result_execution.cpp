#include "yql_ytflow_result_execution.h"
#include "yql_ytflow_utils.h"

#include <yt/yt/client/api/client.h>
#include <yt/yt/core/actions/bind.h>

#include <util/system/guard.h>


namespace NYql::NYtflow::NPrivate {

TResultExecutionContext::TResultExecutionContext(NYT::TCancelableContextPtr context)
    : Context_(std::move(context))
{ }

NYT::TFuture<void> TResultExecutionContext::StartTransaction(
    NYT::NApi::IClientPtr client,
    NYT::NApi::TTransactionStartOptions options,
    NYT::IInvokerPtr invoker)
{
    NYT::TPromise<void> promise;
    NYT::TFuture<void> future;
    {
        auto guard = Guard(Lock_);
        if (Context_->IsCanceled()) {
            return NYT::MakeFuture<void>(NYT::TError(NYT::EErrorCode::Canceled, "Result execution canceled")
                .With(Context_->GetCancelationError()));
        }

        YT_VERIFY(!TransactionStarted_);
        promise = NYT::NewPromise<void>();
        future = TransactionStarted_ = promise.ToFuture().ToUncancelable();
    }

    promise.SetFrom(WrapCancelableAction(Context_, BIND([
        client = std::move(client),
        options = std::move(options)
    ] {
        return client->StartTransaction(NYT::NTransactionClient::ETransactionType::Master, options);
    }))
        .AsyncVia(invoker)
        .Run()
        // Accept ownership even if Shutdown raced with the RPC. Do not use a cancelable invoker here.
        .Apply(BIND(&TResultExecutionContext::RegisterTransaction, NYT::MakeStrong(this))));

    return future;
}

void TResultExecutionContext::RegisterTransaction(const NYT::NApi::ITransactionPtr& transaction)
{
    {
        auto guard = Guard(Lock_);
        YT_VERIFY(!Transaction_);
        Transaction_ = transaction;
    }

    transaction->SubscribeAborted(BIND([weakThis = NYT::MakeWeak(this)] (const NYT::TError& error) {
        if (auto self = weakThis.Lock()) {
            self->Context_->Cancel(error);
        }
    }));
}

NYT::NTransactionClient::TTransactionId TResultExecutionContext::GetTransactionId() const
{
    auto guard = Guard(Lock_);
    YT_VERIFY(Transaction_);
    return Transaction_->GetId();
}

NYT::TFuture<void> TResultExecutionContext::GetShutdownFuture() const
{
    return ShutdownPromise_.ToFuture().ToUncancelable();
}

void TResultExecutionContext::Shutdown()
{
    Context_->Cancel(NYT::TError(NYT::EErrorCode::Canceled, "Result execution closed"));
    NYT::TFuture<void> transactionStarted;
    {
        auto guard = Guard(Lock_);
        if (ShutdownStarted_) {
            return;
        }

        ShutdownStarted_ = true;
        transactionStarted = TransactionStarted_
            ? TransactionStarted_
            : NYT::OKFuture;
    }

    // Abort as soon as ownership is established, independently of the remaining launch work.
    auto aborted = transactionStarted.Apply(BIND([
        this,
        this_ = NYT::MakeStrong(this)
    ] (const NYT::TError& /*error*/) {
        NYT::NApi::ITransactionPtr transaction;
        {
            auto guard = Guard(Lock_);
            transaction = Transaction_;
        }

        return transaction
            ? transaction->Abort()
            : NYT::OKFuture;
    }));
    ShutdownPromise_.SetFrom(aborted);
}

} // namespace NYql::NYtflow::NPrivate
