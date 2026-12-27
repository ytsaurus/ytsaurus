#pragma once

#include "companion_proxy.h"

#include <limits>

namespace NYT::NFlow::NCompanion {

////////////////////////////////////////////////////////////////////////////////

inline constexpr i64 MaxCompanionThrottlerAmount = std::numeric_limits<ui32>::max();
inline constexpr size_t MaxCallbackCount = 256;
inline constexpr size_t MaxCallbackFrameSize = 64_KB;
inline constexpr size_t MaxThrottlerIdSize = 4_KB;

//! Executes a single operation against the job that initiated the batch.
TFuture<NProto::NCompanion::TRspExecuteThrottler> ExecuteThrottler(
    const TCompanionThrottlerAttempt& attempt,
    const NProto::NCompanion::TReqExecuteThrottler& request);

TCompanionProxy::TReqProcessBatchPtr CreateCallbackBatchRetry(
    const TCompanionProxy& proxy,
    const TCompanionProxy::TReqProcessBatch& previous);

TCompanionProxy::TErrorOrRspProcessBatchPtr InvokeBatchWithCallbacks(
    const TCompanionProxy::TReqProcessBatchPtr& request,
    const TCompanionThrottlerAttempt& attempt);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow::NCompanion
