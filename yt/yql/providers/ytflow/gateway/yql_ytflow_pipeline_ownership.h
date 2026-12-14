#pragma once

#include <yt/yt/client/api/public.h>

#include <yt/yt/core/actions/public.h>

#include <yt/yt/core/ypath/public.h>

#include <util/datetime/base.h>

namespace NYql::NYtflow::NPrivate {

////////////////////////////////////////////////////////////////////////////////

// The caller owns the deployment transaction and completes or aborts it after
// deployment. An absent root is initialized atomically in a separate transaction
// so that the existing preparation code can see it.
NYT::TFuture<void> AcquireYqlPipelineMasterLock(
    const NYT::NApi::IClientPtr& client,
    const NYT::NApi::ITransactionPtr& transaction,
    const NYT::NYPath::TYPath& pipelinePath,
    TDuration rpcTimeout,
    const NYT::IInvokerPtr& invoker);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYql::NYtflow::NPrivate
