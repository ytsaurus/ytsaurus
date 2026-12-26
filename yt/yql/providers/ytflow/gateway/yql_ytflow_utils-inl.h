#ifndef YQL_YTFLOW_UTILS_INL_H_
#error "Direct inclusion of this file is not allowed, include yql_ytflow_utils.h"
// For the sake of sane code completion.
#include "yql_ytflow_utils.h"
#endif

namespace NYql::NYtflow::NPrivate {

template <class TResult, class... TArgs>
auto WrapCancelableAction(
    NYT::TCancelableContextPtr context,
    NYT::TCallback<TResult(TArgs...)> action)
{
    return BIND([
        context = std::move(context),
        action = std::move(action)
    ] (TArgs... args) -> TResult {
        ThrowIfCanceled(context);
        return action(std::forward<TArgs>(args)...);
    });
}

template <class TResult>
TResult InvokeCancelableAction(
    NYT::TCancelableContextPtr context,
    NYT::TCallback<TResult()> action)
{
    return WrapCancelableAction(std::move(context), std::move(action))();
}

} // namespace NYql::NYtflow::NPrivate
