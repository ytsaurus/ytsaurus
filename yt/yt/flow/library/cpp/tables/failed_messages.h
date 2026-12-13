#pragma once

#include "public.h"

#include <yt/yt/flow/library/cpp/common/output_collector.h>

#include <yt/yt/flow/library/cpp/misc/public.h>
#include <yt/yt/flow/library/cpp/status_profiler/public.h>

#include <yt/yt/client/ypath/public.h>

#include <yt/yt/library/profiling/sensor.h>

#include <yt/yt/core/concurrency/public.h>

#include <yt/yt/core/yson/string.h>

namespace NYT::NFlow::NTables {

////////////////////////////////////////////////////////////////////////////////

struct TPreparedFailedMessage
{
    TInputMessageConstPtr Message;
    std::string Payload;
    TStreamSpecId StreamSpecId;
    TInstant FailedAt;
    NYson::TYsonString Diagnostic;
};

class TFailedMessagesStore
    : public TRefCounted
{
public:
    TFailedMessagesStore(
        TContextPtr context,
        TStreamSpecsPtr streamSpecs,
        std::string workerId,
        TFlowCoreTarget flowCoreTarget,
        NConcurrency::IThroughputThrottlerPtr writeThrottler,
        IStatusErrorStatePtr writeQuotaErrorState);

    std::vector<TPreparedFailedMessage> Prepare(
        const TPartitionId& partitionId,
        TSystemTimestamp systemTimestamp,
        const std::vector<TFailedMessage>& messages);

    void Write(
        const IRetryableTransactionPtr& transaction,
        const TComputationId& computationId,
        const TPartitionId& partitionId,
        TSystemTimestamp systemTimestamp,
        const std::vector<TFailedMessage>& messages);

private:
    const TContextPtr Context_;
    const TStreamSpecsPtr StreamSpecs_;
    const std::string WorkerId_;
    const TFlowCoreTarget FlowCoreTarget_;
    const NConcurrency::IThroughputThrottlerPtr WriteThrottler_;
    const IStatusErrorStatePtr WriteQuotaErrorState_;
    const NYPath::TYPath TablePath_;
    const NProfiling::TCounter CapturedRows_;
};

DEFINE_REFCOUNTED_TYPE(TFailedMessagesStore);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow::NTables
