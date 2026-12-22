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
    std::optional<TStreamSpecId> StreamSpecId;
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

    //! Registers at most one non-empty batch of failures per epoch.
    void Register(
        const TComputationId& computationId,
        const TPartitionId& partitionId,
        TSystemTimestamp systemTimestamp,
        std::vector<TFailedMessage> messages);

    void Sync(const IRetryableTransactionPtr& transaction);

private:
    struct TPendingBatch
    {
        TComputationId ComputationId;
        TPartitionId PartitionId;
        TSystemTimestamp SystemTimestamp;
        std::vector<TFailedMessage> Messages;
    };

    const TContextPtr Context_;
    // Null for source inputs whose schemas are supplied by the connector.
    const TStreamSpecsPtr StreamSpecs_;
    const std::string WorkerId_;
    const TFlowCoreTarget FlowCoreTarget_;
    const NConcurrency::IThroughputThrottlerPtr WriteThrottler_;
    const IStatusErrorStatePtr WriteQuotaErrorState_;
    const NYPath::TYPath TablePath_;
    const NProfiling::TCounter CapturedRows_;

    std::optional<TPendingBatch> PendingBatch_;
};

DEFINE_REFCOUNTED_TYPE(TFailedMessagesStore);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow::NTables
