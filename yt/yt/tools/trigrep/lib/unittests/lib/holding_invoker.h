#pragma once

#include <yt/yt/core/actions/future.h>
#include <yt/yt/core/actions/invoker_detail.h>

#include <library/cpp/yt/system/spin_lock.h>

#include <vector>

namespace NYT::NTrigrep::NTesting {

////////////////////////////////////////////////////////////////////////////////

class THoldingInvoker
    : public TInvokerWrapper<false>
{
public:
    explicit THoldingInvoker(IInvokerPtr underlyingInvoker);

    using TInvokerWrapper::Invoke;

    void Invoke(TClosure callback) override;

    TFuture<void> Hold(int passCount, int count);
    int GetHeldCount();
    void Release();

private:
    const TPromise<void> WantedCountHeld_ = NewPromise<void>();

    YT_DECLARE_SPIN_LOCK(TSpinLock, Lock_);
    bool Holding_ = false;
    int PassCount_ = 0;
    int WantedHeldCount_ = 0;
    std::vector<TClosure> Held_;
};

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NTrigrep::NTesting
