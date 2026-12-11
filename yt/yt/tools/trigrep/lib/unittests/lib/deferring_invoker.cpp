#include "deferring_invoker.h"

#include <yt/yt/core/actions/invoker_util.h>

namespace NYT::NTrigrep::NTesting {

////////////////////////////////////////////////////////////////////////////////

TDeferringInvoker::TDeferringInvoker()
    : TInvokerWrapper(GetSyncInvoker())
{ }

void TDeferringInvoker::Invoke(TClosure callback)
{
    Callbacks_.push_back(std::move(callback));
}

int TDeferringInvoker::GetPendingCount() const
{
    return std::ssize(Callbacks_);
}

void TDeferringInvoker::RunNext()
{
    auto callback = std::move(Callbacks_[0]);
    Callbacks_.pop_front();
    callback();
}

void TDeferringInvoker::RunAll()
{
    while (!Callbacks_.empty()) {
        RunNext();
    }
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NTrigrep::NTesting
