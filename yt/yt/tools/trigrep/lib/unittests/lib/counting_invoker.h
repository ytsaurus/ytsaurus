#pragma once

#include <yt/yt/core/actions/invoker_detail.h>

#include <atomic>

namespace NYT::NTrigrep::NTesting {

////////////////////////////////////////////////////////////////////////////////

class TCountingInvoker
    : public TInvokerWrapper<false>
{
public:
    explicit TCountingInvoker(IInvokerPtr underlyingInvoker);

    using TInvokerWrapper::Invoke;

    void Invoke(TClosure callback) override;

    int GetInvokeCount() const;
    int GetFinishedCount() const;

private:
    std::atomic<int> InvokeCount_ = 0;
    std::atomic<int> FinishedCount_ = 0;
};

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NTrigrep::NTesting
