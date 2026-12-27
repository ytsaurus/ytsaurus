#include "holding_invoker.h"

namespace NYT::NTrigrep::NTesting {

////////////////////////////////////////////////////////////////////////////////

THoldingInvoker::THoldingInvoker(IInvokerPtr underlyingInvoker)
    : TInvokerWrapper(std::move(underlyingInvoker))
{ }

void THoldingInvoker::Invoke(TClosure callback)
{
    auto guard = Guard(Lock_);
    if (!Holding_ || PassCount_ > 0) {
        if (Holding_) {
            --PassCount_;
        }
        guard.Release();
        UnderlyingInvoker_->Invoke(std::move(callback));
        return;
    }
    Held_.push_back(std::move(callback));
    if (std::ssize(Held_) == WantedHeldCount_) {
        guard.Release();
        WantedCountHeld_.Set();
    }
}

TFuture<void> THoldingInvoker::Hold(int passCount, int count)
{
    auto guard = Guard(Lock_);
    Holding_ = true;
    PassCount_ = passCount;
    WantedHeldCount_ = count;
    return WantedCountHeld_.ToFuture();
}

int THoldingInvoker::GetHeldCount()
{
    auto guard = Guard(Lock_);
    return std::ssize(Held_);
}

void THoldingInvoker::Release()
{
    std::vector<TClosure> held;
    {
        auto guard = Guard(Lock_);
        Holding_ = false;
        held = std::exchange(Held_, {});
    }
    for (auto& callback : held) {
        UnderlyingInvoker_->Invoke(std::move(callback));
    }
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NTrigrep::NTesting
