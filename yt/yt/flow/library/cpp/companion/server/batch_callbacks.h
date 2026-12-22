#pragma once

#include "public.h"

#include <yt/yt/flow/library/cpp/companion/proto/companion_service.pb.h>

#include <yt/yt/core/actions/future.h>

#include <yt/yt/core/rpc/public.h>

#include <library/cpp/yt/system/spin_lock.h>

namespace NYT::NFlow::NCompanionServer {

////////////////////////////////////////////////////////////////////////////////

//! One physical ProcessBatchWithCallbacks attempt.
class TBatchCallbacks
    : public TRefCounted
{
public:
    TBatchCallbacks(NRpc::IServiceContextPtr context, IInvokerPtr invoker);

    TFuture<NProto::NCompanion::TRspExecuteThrottler> Invoke(
        const NProto::NCompanion::TReqExecuteThrottler& request);

    void Finish();
    void Abort(const TError& error);

private:
    using TResponse = NProto::NCompanion::TRspExecuteThrottler;

    const NRpc::IServiceContextPtr Context_;
    const IInvokerPtr Invoker_;

    YT_DECLARE_SPIN_LOCK(TSpinLock, Lock_);
    THashMap<ui64, TPromise<TResponse>> Pending_;
    ui64 LastCallId_ = 0;
    bool Finishing_ = false;
    TError Error_;

    void Cancel(ui64 callId, const TError& error);
    void WatchWrite(const TFuture<void>& futureWrite);
    void ReadResult();
    void OnResult(const TErrorOr<TSharedRef>& frameOrError);
};

DEFINE_REFCOUNTED_TYPE(TBatchCallbacks);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow::NCompanionServer
