#pragma once

#include <yt/yt/client/api/transaction.h>
#include <yt/yt/core/actions/cancelable_context.h>
#include <yt/yt/core/actions/future.h>

#include <util/system/spinlock.h>


namespace NYql::NYtflow::NPrivate {

DECLARE_REFCOUNTED_CLASS(TResultExecutionContext);

// Owns the runtime transaction until the query session closes.
class TResultExecutionContext
    : public NYT::TRefCounted
{
public:
    explicit TResultExecutionContext(NYT::TCancelableContextPtr context);

    // Once started, acquisition and registration are not canceled by the caller.
    NYT::TFuture<void> StartTransaction(
        NYT::NApi::IClientPtr client,
        NYT::NApi::TTransactionStartOptions options,
        NYT::IInvokerPtr invoker);

    NYT::NTransactionClient::TTransactionId GetTransactionId() const;

    // Completes when Shutdown has drained transaction acquisition and abort.
    NYT::TFuture<void> GetShutdownFuture() const;

    void Shutdown();

private:
    void RegisterTransaction(const NYT::NApi::ITransactionPtr& transaction);

private:
    const NYT::TCancelableContextPtr Context_;
    const NYT::TPromise<void> ShutdownPromise_ = NYT::NewPromise<void>();
    mutable TSpinLock Lock_;
    NYT::TFuture<void> TransactionStarted_;
    NYT::NApi::ITransactionPtr Transaction_;
    bool ShutdownStarted_ = false;
};

DEFINE_REFCOUNTED_TYPE(TResultExecutionContext);

} // namespace NYql::NYtflow::NPrivate
