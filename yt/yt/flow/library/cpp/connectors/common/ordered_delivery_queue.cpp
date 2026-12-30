#include "ordered_delivery_queue.h"

namespace NYT::NFlow {

TFuture<void> TOrderedDeliveryQueue::Enqueue(TFuture<void> deliveryFuture)
{
    auto promise = NewPromise<void>();
    ui64 deliveryId;
    bool subscribe = false;
    bool processCompletedDeliveries = false;
    {
        auto guard = Guard(Lock_);
        deliveryId = NextDeliveryId_++;
        if (TerminalError_) {
            CompletedDeliveries_.emplace_back(promise, *TerminalError_);
            if (!ProcessingCompletedDeliveries_) {
                ProcessingCompletedDeliveries_ = true;
                processCompletedDeliveries = true;
            }
        } else {
            PendingDeliveries_.push_back({
                .Id = deliveryId,
                .Promise = promise,
            });
            subscribe = true;
        }
    }
    if (subscribe) {
        deliveryFuture.Subscribe(BIND(&TOrderedDeliveryQueue::OnDeliveryFinished, MakeStrong(this), deliveryId));
    }
    if (processCompletedDeliveries) {
        ProcessCompletedDeliveries();
    }
    return promise.ToFuture();
}

std::optional<TError> TOrderedDeliveryQueue::GetTerminalError()
{
    auto guard = Guard(Lock_);
    return TerminalError_;
}

void TOrderedDeliveryQueue::OnDeliveryFinished(ui64 deliveryId, const TError& error)
{
    bool processCompletedDeliveries = false;
    {
        auto guard = Guard(Lock_);
        if (PendingDeliveries_.empty() || deliveryId < PendingDeliveries_.front().Id) {
            return;
        }

        auto index = deliveryId - PendingDeliveries_.front().Id;
        if (index >= PendingDeliveries_.size()) {
            return;
        }
        PendingDeliveries_[index].Result = error;

        while (!PendingDeliveries_.empty() && PendingDeliveries_.front().Result) {
            auto delivery = std::move(PendingDeliveries_.front());
            PendingDeliveries_.pop_front();
            auto result = *delivery.Result;
            CompletedDeliveries_.emplace_back(std::move(delivery.Promise), result);
            if (!result.IsOK()) {
                TerminalError_ = result;
                for (auto& pendingDelivery : PendingDeliveries_) {
                    CompletedDeliveries_.emplace_back(std::move(pendingDelivery.Promise), result);
                }
                PendingDeliveries_.clear();
                break;
            }
        }

        if (!CompletedDeliveries_.empty() && !ProcessingCompletedDeliveries_) {
            ProcessingCompletedDeliveries_ = true;
            processCompletedDeliveries = true;
        }
    }

    if (processCompletedDeliveries) {
        ProcessCompletedDeliveries();
    }
}

void TOrderedDeliveryQueue::ProcessCompletedDeliveries()
{
    while (true) {
        std::deque<std::pair<TPromise<void>, TError>> completedDeliveries;
        {
            auto guard = Guard(Lock_);
            if (CompletedDeliveries_.empty()) {
                ProcessingCompletedDeliveries_ = false;
                return;
            }
            std::swap(completedDeliveries, CompletedDeliveries_);
        }

        for (auto& [promise, result] : completedDeliveries) {
            promise.Set(std::move(result));
        }
    }
}

} // namespace NYT::NFlow
