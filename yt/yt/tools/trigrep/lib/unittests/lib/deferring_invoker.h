#pragma once

#include <yt/yt/core/actions/invoker_detail.h>

#include <deque>

namespace NYT::NTrigrep::NTesting {

////////////////////////////////////////////////////////////////////////////////

class TDeferringInvoker
    : public TInvokerWrapper<false>
{
public:
    TDeferringInvoker();

    using TInvokerWrapper::Invoke;

    void Invoke(TClosure callback) override;

    int GetPendingCount() const;
    void RunNext();
    void RunAll();

private:
    std::deque<TClosure> Callbacks_;
};

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NTrigrep::NTesting
