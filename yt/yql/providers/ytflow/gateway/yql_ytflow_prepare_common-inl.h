#ifndef YQL_YTFLOW_PREPARE_COMMON_INL_H_
#error "Direct inclusion of this file is not allowed, include yql_ytflow_prepare_common.h"
// For the sake of sane code completion.
#include "yql_ytflow_prepare_common.h"
#endif

namespace NYql::NYtflow::NPrepare::NPrivate {

template <class TResult, class... TArgs>
auto TPrepareAction::WrapRequest(NYT::TCallback<TResult(TArgs...)> request) const
{
    return BIND([
        this,
        this_ = NYT::MakeStrong(this),
        request = std::move(request)
    ] (TArgs... args) -> TResult {
        BeforeRequest();
        return request(std::forward<TArgs>(args)...);
    });
}

} // namespace NYql::NYtflow::NPrepare::NPrivate
