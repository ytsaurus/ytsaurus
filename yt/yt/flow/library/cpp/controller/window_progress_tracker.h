#pragma once

#include "watermark.h"

#include <yt/yt/flow/library/cpp/common/flow_view.h>

namespace NYT::NFlow::NController {

////////////////////////////////////////////////////////////////////////////////

struct TPendingInflightPoints
{
    std::vector<TInflightPointPtr> Points;
    // The first worker report starts with the commit retained from its previous heartbeat.
    NTransactionClient::TTimestamp FirstReportedCommitTimestamp = NTransactionClient::NullTimestamp;
    NTransactionClient::TTimestamp FirstSkippedTimestamp = NTransactionClient::MaxTimestamp;
};

using TJobInflightPoints = THashMap<TJobId, TPendingInflightPoints>;

constexpr int MaxPendingInflightPointsPerJob = 256;

void AppendPendingInflightPoints(
    TPendingInflightPoints* pending,
    const std::vector<TInflightPointPtr>& history);

struct TComputationProgressObservation
{
    THashMap<TKey, TAvailabilityGroupOrigin> Groups;
    THashMap<TStreamId, TStreamInflightBounds> FutureBounds;
    THashMap<TJobId, TJobStatusPtr> JobReports;
};

struct TWindowProgressResult
{
    THashMap<TComputationId, THashMap<TStreamId, TStreamStatusPtr>> Streams;
    THashMap<TComputationId, TSourceWatermarkPolicyResult> SourcePolicies;
};

class TWindowProgressTracker
{
public:
    //! The static topology and source watermark policies apply for the lifetime of the tracker.
    TWindowProgressTracker(const TPipelineSpec& spec, const TExtendedPipelineSpec& extendedSpec);
    ~TWindowProgressTracker();

    //! Selects partition commits at or before |observedAt| in the layout epoch of |state|.
    //! The caller applies the returned statuses and may retry #Process() before persistence.
    TWindowProgressResult Process(
        const TFlowState& state,
        const TJobInflightPoints& incoming,
        const THashMap<TComputationId, TComputationProgressObservation>& observations,
        NTransactionClient::TTimestamp observedAt);

    //! Accepts the prepared observations and releases history after the flow state is persisted.
    void Commit();

    i64 GetRawPointCount() const;
    i64 GetAggregatePointCount() const;

private:
    struct TComputationHistory;
    using THistories = THashMap<TComputationId, std::unique_ptr<TComputationHistory>>;

    struct TStream
    {
        TComputationId ComputationId;
        TStreamId StreamId;
        std::vector<int> Parents;
    };

    const THashMap<TComputationId, TComputationSpecPtr> Specs_;
    //! Parents precede their children in the validated stream DAG.
    std::vector<TStream> Streams_;

    i64 RawPointCount_ = 0;
    i64 AggregatePointCount_ = 0;
    i64 Epoch_ = -1;
    std::optional<i64> PreparedEpoch_;
    THistories Histories_;
    THistories NewEpochHistories_;
};

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow::NController
