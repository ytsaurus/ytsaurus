#pragma once

#include "config.h"

#include <yt/yt/client/api/public.h>

#include <yt/yt/client/transaction_client/public.h>

#include <yt/yt/core/actions/future.h>

#include <yt/yt/core/concurrency/public.h>

#include <yt/yt/core/yson/public.h>

#include <library/cpp/yt/system/spin_lock.h>

namespace NYT::NFlow::NAgent {

////////////////////////////////////////////////////////////////////////////////

class TFlowAgentSnapshotReconciler
    : public TRefCounted
{
public:
    TFlowAgentSnapshotReconciler(
        IInvokerPtr invoker,
        NApi::IClientPtr stateClient,
        NApi::IClientPtr targetClient,
        TFlowAgentConfigPtr config);

    void Start(NTransactionClient::TTransactionId leaderTransactionId);
    TFuture<void> Stop();
    void BuildOrchid(NYson::IYsonConsumer* consumer) const;

    //! Executes a complete pass without periodic scheduling.
    void ReconcileOnce(NTransactionClient::TTransactionId leaderTransactionId);

private:
    const NApi::IClientPtr StateClient_;
    const NApi::IClientPtr TargetClient_;
    const TFlowAgentConfigPtr Config_;
    const NConcurrency::TPeriodicExecutorPtr Executor_;

    mutable YT_DECLARE_SPIN_LOCK(TSpinLock, Lock_);
    bool Started_ = false;
    NTransactionClient::TTransactionId LeaderTransactionId_;
    TInstant LastPassAt_;
    TError CurrentError_;
    NObjectClient::TObjectId LastSnapshotId_;

    void Reconcile();
};

DEFINE_REFCOUNTED_TYPE(TFlowAgentSnapshotReconciler)

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow::NAgent
