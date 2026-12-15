#pragma once

#include "public.h"

#include <yt/yt/core/actions/future.h>

#include <library/cpp/yt/system/spin_lock.h>

#include <deque>
#include <optional>

namespace NYT::NFlow {

class TOrderedDeliveryQueue
    : public TRefCounted
{
public:
    TOrderedDeliveryQueue() = default;

    TFuture<void> Enqueue(TFuture<void> deliveryFuture);

    std::optional<TError> GetTerminalError();

private:
    struct TPendingDelivery
    {
        ui64 Id;
        TPromise<void> Promise;
        std::optional<TError> Result;
    };

    void OnDeliveryFinished(ui64 deliveryId, const TError& error);
    void ProcessCompletedDeliveries();

    YT_DECLARE_SPIN_LOCK(TSpinLock, Lock_);
    ui64 NextDeliveryId_ = 0;
    std::optional<TError> TerminalError_;
    std::deque<TPendingDelivery> PendingDeliveries_;
    std::deque<std::pair<TPromise<void>, TError>> CompletedDeliveries_;
    bool ProcessingCompletedDeliveries_ = false;
};

DEFINE_REFCOUNTED_TYPE(TOrderedDeliveryQueue);

} // namespace NYT::NFlow
