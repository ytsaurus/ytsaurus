#include "counting_invoker.h"

#include <yt/yt/core/actions/bind.h>

namespace NYT::NTrigrep::NTesting {

////////////////////////////////////////////////////////////////////////////////

TCountingInvoker::TCountingInvoker(IInvokerPtr underlyingInvoker)
    : TInvokerWrapper(std::move(underlyingInvoker))
{ }

void TCountingInvoker::Invoke(TClosure callback)
{
    ++InvokeCount_;
    UnderlyingInvoker_->Invoke(BIND_NO_PROPAGATE([this_ = MakeStrong(this), callback = std::move(callback)] {
        callback();
        ++this_->FinishedCount_;
    }));
}

int TCountingInvoker::GetInvokeCount() const
{
    return InvokeCount_.load();
}

int TCountingInvoker::GetFinishedCount() const
{
    return FinishedCount_.load();
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NTrigrep::NTesting
