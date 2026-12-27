#pragma once

#include "config.h"
#include "state.h"

#include <yt/yt/client/api/public.h>

#include <yt/yt/client/object_client/public.h>

#include <yt/yt/client/transaction_client/public.h>

#include <yt/yt/core/actions/future.h>

#include <yt/yt/core/concurrency/public.h>

#include <yt/yt/core/yson/public.h>

#include <yt/yt/core/ypath/public.h>

#include <yt/yt/core/ytree/public.h>

#include <library/cpp/yt/system/spin_lock.h>

namespace NYT::NFlow::NAgent {

////////////////////////////////////////////////////////////////////////////////

std::optional<TFlowPipelineMetadata> ParseFlowPipelineMetadata(
    const NYTree::IAttributeDictionary& attributes,
    NObjectClient::TObjectId expectedId);

NYson::TYsonString ValidateFlowPipelineStatusDescription(const NYson::TYsonString& description);

////////////////////////////////////////////////////////////////////////////////

class TFlowAgentPoller
    : public TRefCounted
{
public:
    TFlowAgentPoller(
        IInvokerPtr controlInvoker,
        IInvokerPtr pollInvoker,
        NApi::IClientPtr stateClient,
        NApi::IClientPtr targetClient,
        TFlowAgentConfigPtr config);

    void Start(NTransactionClient::TTransactionId leaderTransactionId);
    TFuture<void> Stop();
    void BuildOrchid(NYson::IYsonConsumer* consumer) const;

    //! Executes a complete pass without periodic scheduling.
    void PollOnce(NTransactionClient::TTransactionId leaderTransactionId);

private:
    const IInvokerPtr PollInvoker_;
    const NApi::IClientPtr StateClient_;
    const NApi::IClientPtr TargetClient_;
    const TFlowAgentConfigPtr Config_;
    const NConcurrency::TPeriodicExecutorPtr Executor_;

    mutable YT_DECLARE_SPIN_LOCK(TSpinLock, Lock_);
    bool Started_ = false;
    NTransactionClient::TTransactionId LeaderTransactionId_;
    TInstant LastPassAt_;
    TError CurrentError_;

    void Poll();
    void PollPipeline(
        const std::string& pipelineId,
        NTransactionClient::TTransactionId leaderTransactionId);
};

DEFINE_REFCOUNTED_TYPE(TFlowAgentPoller)

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow::NAgent
