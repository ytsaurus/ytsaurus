#include "buffer_state_manager.h"
#include "job_spec.h"

#include "private.h"

#include <yt/yt/flow/library/cpp/buffers/epoch_cycle_tracker.h>
#include <yt/yt/flow/library/cpp/buffers/max_rate_estimator.h>
#include <yt/yt/flow/library/cpp/buffers/offered_rate_estimator.h>

#include <yt/yt/flow/library/cpp/common/flow_view.h>
#include <yt/yt/flow/library/cpp/common/job_directory.h>
#include <yt/yt/flow/library/cpp/common/spec.h>

#include <yt/yt/flow/library/cpp/misc/counter.h>

#include <yt/yt/core/misc/collection_helpers.h>

#include <yt/yt/core/concurrency/periodic_executor.h>

#include <library/cpp/yt/memory/atomic_intrusive_ptr.h>
#include <library/cpp/yt/memory/new.h>

#include <cmath>

namespace NYT::NFlow::NWorker {

using namespace NThreading;
using namespace NConcurrency;

////////////////////////////////////////////////////////////////////////////////

namespace {

constexpr i64 SideInflation(bool isInput)
{
    return isInput ? InputMessageExtraTechnicalMemoryCost : OutputMessageExtraTechnicalMemoryCost;
}

constexpr double MaxSaneIORatio = 1000.0;

} // namespace

////////////////////////////////////////////////////////////////////////////////

class TBufferStateManager
    : public IBufferStateManager
{
private:
    struct TStreamData
    {
        TStreamLimitUsageStatePtr LimitUsageState;
        //! Input side only: fed by the input buffer, window managed here.
        TOfferedRateEstimatorPtr OfferedRateEstimator;
        TSimpleEmaCounter PushDemand;
        //! Raw bytes rate: drained for inputs, produced for outputs; feeds /io_ratio.
        TSimpleEmaCounter RawBytesRate;
        //! Output side only: produced inflated bytes rate for the I/O ratio fast path.
        std::optional<TSimpleEmaCounter> ProducedInflatedBytesRate;
        TStreamUsage LastReportedUsage;

        NProfiling::TGauge LimitBytesGauge;
        NProfiling::TGauge DemandGauge;
        NProfiling::TGauge SizeGauge;
        NProfiling::TGauge PendingInflatedBytesGauge;
        NProfiling::TGauge MeasuredDemandGauge;
        NProfiling::TGauge BaselineDemandGauge;
        NProfiling::TCounter RegisteredBytesCounter;
        NProfiling::TCounter UnregisteredBytesCounter;
        NProfiling::TGauge MessageCountGauge;
        NProfiling::TCounter RegisteredCountCounter;
        NProfiling::TCounter UnregisteredCountCounter;
        NProfiling::TGauge UtilizationGauge;
        NProfiling::TGauge IORatioGauge;
    };

    struct TSideState
    {
        THashMap<TStreamId, TStreamData> Streams;
    };

    //! V2 issuance state of one stream-side limit entity.
    struct TIssuanceState
    {
        //! Windowed-max drain rate; the bucket adapts to the job's epoch cycle.
        TMaxRateEstimator MaxDrainRate;
        //! Headroom above the used peak; what probes beyond measured demand.
        i64 Headroom = 0;
        i64 IssuedLimit = -1;
        //! Demand seen at the last headroom growth. Input probing requires demand
        //! growth; output probing may also grow when the previous grant becomes resident.
        double LastProbeDemand = 0;
        //! Warm-start demand floor: keeps the seeded sizing (demandFloor and drain cap)
        //! effective until the max-rate estimator produces its first own value —
        //! otherwise a small instant estimate (e.g. the offered rate of an old
        //! backlog) would collapse the drain cap right after the seed.
        double SeedDemand = 0;
        //! Slow EMA of the planned demand, fed to the persisted warmup: the
        //! instantaneous demand is spiky, and every >25% wiggle would turn an
        //! otherwise-empty epoch transaction into a state write.
        double SmoothedDemand = 0;
    };

    struct TJobState
    {
        TComputationId ComputationId;
        TSideState Input;
        TSideState Output;
        THashMap<TStreamId, TIssuanceState> InputIssuance;
        THashMap<TStreamId, TIssuanceState> OutputIssuance;
        TEpochCycleTrackerPtr InputEpochCycleTracker;
        NProfiling::TGauge EpochCycleGauge;
        //! Slow EMA of the median cycle for the persisted warmup (see
        //! TIssuanceState::SmoothedDemand for the rationale).
        double SmoothedEpochCycleSeconds = 0;
        bool SeededFromWarmup = false;
    };

    struct TStreamPlan
    {
        TStreamData* StreamData = nullptr;
        TIssuanceState* Issuance = nullptr;
        const TDynamicBufferStateManagerSpec::TOneSideBufferSpecPtr* Spec = nullptr;
        double Demand = 0;
        std::optional<double> OverrideLimit;
        double* TotalDemand = nullptr;
        bool IsInput = false;
        bool HasBacklog = false;
        double PeakInflightBytes = 0;
        double UsedInflatedBytes = 0;
        double PendingInflatedBytes = 0;
        double EpochCycleSeconds = 0;
        double MaxDurationSeconds = 0;
        bool AutomaticDurationApplied = false;
        i64 WantedLimit = 0;
        i64 DemandBackedWantedLimit = 0;
        double SpeculativeResident = 0;
        double ResidentAwareSpeculativeWantedLimit = 0;
        //! Set only while orchid diagnostics are enabled.
        TBufferStreamDiagnostics* Diagnostics = nullptr;
    };

public:
    TBufferStateManager(
        IInvokerPtr invoker,
        IJobDirectoryPtr jobDirectory,
        TDynamicBufferStateManagerSpecPtr dynamicSpec,
        std::function<TInstant()> timeProvider,
        std::vector<TWorkerGroupId> workerGroups)
        : JobDirectory_(std::move(jobDirectory))
        , TimeProvider_(std::move(timeProvider))
        , WorkerGroups_(std::move(workerGroups))
        , DynamicSpec_(std::move(dynamicSpec))
        , BufferManagementExecutor_(New<TPeriodicExecutor>(
            invoker,
            BIND(&TBufferStateManager::ManageBuffers, MakeWeak(this)),
            DynamicSpec_->ManagePeriod))
    { }

    void Initialize()
    {
        BufferManagementExecutor_->Start();
    }

    TJobStreamLimitUsageStates RegisterJob(TJobId jobId, const TJobSpecPtr& jobSpec) override
    {
        auto guard = Guard(Lock_);

        auto demandWindow = DynamicSpec_->DemandWindow;
        const auto& computationId = jobSpec->Partition->ComputationId;
        auto computationProfiler = WorkerProfiler()
            .WithTag("computation_id", computationId.Underlying())
            .WithPrefix("/buffer_state/computations");
        auto seedSide = [&] (const auto& specStreamIds, i64 guarantee, bool isInput, TStringBuf sidePrefix) {
            TSideState side;
            for (const auto& streamId : specStreamIds) {
                auto& streamData = side.Streams[streamId];
                streamData.LimitUsageState = New<TStreamLimitUsageState>(SideInflation(isInput));
                streamData.LimitUsageState->SetLimitBytes(guarantee);
                if (isInput) {
                    streamData.OfferedRateEstimator = New<TOfferedRateEstimator>(demandWindow);
                    streamData.LimitUsageState->SetDiagnosticsEnabled(DynamicSpec_->EnableOrchidDiagnostics);
                } else {
                    streamData.ProducedInflatedBytesRate.emplace(demandWindow);
                }
                streamData.PushDemand.SetWindow(demandWindow);
                streamData.RawBytesRate.SetWindow(demandWindow);
                auto streamProfiler = computationProfiler
                    .WithPrefix(sidePrefix)
                    .WithTag("stream_id", streamId.Underlying());
                // TODO(pechatnov): rename /size -> /used_inflated_bytes, /limit -> /limit_inflated_bytes,
                // /pending_size -> /pending_inflated_bytes.
                streamData.LimitBytesGauge = streamProfiler.Gauge("/limit");
                streamData.DemandGauge = streamProfiler.Gauge("/demand");
                streamData.SizeGauge = streamProfiler.Gauge("/size");
                streamData.PendingInflatedBytesGauge = streamProfiler.WithDefaultDisabled().Gauge("/pending_size");
                streamData.MeasuredDemandGauge = streamProfiler.Gauge("/measured_demand");
                streamData.BaselineDemandGauge = streamProfiler.Gauge("/baseline_demand");
                streamData.RegisteredBytesCounter = streamProfiler.Counter("/registered_bytes");
                streamData.UnregisteredBytesCounter = streamProfiler.Counter("/unregistered_bytes");
                streamData.MessageCountGauge = streamProfiler.Gauge("/message_count");
                streamData.RegisteredCountCounter = streamProfiler.Counter("/registered_count");
                streamData.UnregisteredCountCounter = streamProfiler.Counter("/unregistered_count");
                streamData.UtilizationGauge = streamProfiler.Gauge("/utilization");
                if (!isInput) {
                    streamData.IORatioGauge = streamProfiler.Gauge("/io_ratio");
                }
            }
            return side;
        };
        auto jobState = TJobState{
            .ComputationId = computationId,
            .Input = seedSide(jobSpec->ComputationSpec->InputStreamIds, DynamicSpec_->InputBuffer->JobGuarantee, /*isInput*/ true, "/input"),
            .Output = seedSide(jobSpec->ComputationSpec->OutputStreamIds, DynamicSpec_->OutputBuffer->JobGuarantee, /*isInput*/ false, "/output"),
            .InputEpochCycleTracker = New<TEpochCycleTracker>(),
            .EpochCycleGauge = computationProfiler.Gauge("/input_epoch_cycle_median"),
        };
        TJobStreamLimitUsageStates states;
        auto exportStates = [] (const TSideState& side) {
            TStreamLimitUsageStateMap map;
            map.reserve(side.Streams.size());
            for (const auto& [streamId, streamData] : side.Streams) {
                map.emplace(streamId, streamData.LimitUsageState);
            }
            return map;
        };
        states.Input = exportStates(jobState.Input);
        states.Output = exportStates(jobState.Output);
        states.InputEpochCycleTracker = jobState.InputEpochCycleTracker;
        for (const auto& [streamId, streamData] : jobState.Input.Streams) {
            states.InputOfferedRateEstimators.emplace(streamId, streamData.OfferedRateEstimator);
        }

        if (DynamicSpec_->EnableV2) {
            for (const auto& streamId : jobSpec->ComputationSpec->InputStreamIds) {
                jobState.InputIssuance.try_emplace(streamId);
            }
            for (const auto& streamId : jobSpec->ComputationSpec->OutputStreamIds) {
                jobState.OutputIssuance.try_emplace(streamId);
            }
        }

        EmplaceOrCrash(JobIdToState_, jobId, std::move(jobState));
        return states;
    }

    bool IsV2Enabled() override
    {
        auto guard = Guard(Lock_);
        return DynamicSpec_->EnableV2;
    }

    TDuration GetWarmupRefreshPeriod() override
    {
        auto guard = Guard(Lock_);
        return DynamicSpec_->WarmupRefreshPeriod;
    }

    TPartitionBufferWarmup GetJobWarmup(TJobId jobId) override
    {
        auto guard = Guard(Lock_);

        TPartitionBufferWarmup warmup;
        auto it = JobIdToState_.find(jobId);
        if (it == JobIdToState_.end() || !DynamicSpec_->EnableV2) {
            return warmup;
        }
        auto& jobState = it->second;
        auto fillDemands = [] (const TSideState& side, THashMap<TStreamId, double>& demands) {
            for (const auto& [streamId, streamData] : side.Streams) {
                if (double demand = streamData.LimitUsageState->GetEstimatedInflatedSpeed(); demand > 0) {
                    demands[streamId] = demand;
                }
            }
        };
        fillDemands(jobState.Input, warmup.InputSpeeds);
        fillDemands(jobState.Output, warmup.OutputSpeeds);
        if (jobState.SmoothedEpochCycleSeconds > 0) {
            warmup.EpochCycleSeconds = jobState.SmoothedEpochCycleSeconds;
        }
        return warmup;
    }

    void SeedJob(TJobId jobId, const TPartitionBufferWarmup& bufferWarmup) override
    {
        auto guard = Guard(Lock_);

        auto it = JobIdToState_.find(jobId);
        if (it == JobIdToState_.end() || it->second.SeededFromWarmup) {
            return;
        }
        SeedFromWarmup(it->second, bufferWarmup);
    }

    //! Warm start: seed headroom (and the epoch cycle) from the persisted converged
    //! sizing of this partition (delivered with the partition spec), so the first
    //! manage tick issues the previous steady-state limits instead of ramping from
    //! the floor.
    void SeedFromWarmup(TJobState& jobState, const TPartitionBufferWarmup& warmup)
    {
        if (!DynamicSpec_->EnableV2 ||
            (warmup.InputSpeeds.empty() && warmup.OutputSpeeds.empty()))
        {
            return;
        }
        jobState.SeededFromWarmup = true;
        // Sanitize the persisted cycle: a hand-corrupted YSON could carry NaN or a
        // huge value that would poison the sizing math or overflow TDuration.
        const double epochCycleSeconds =
            std::isfinite(warmup.EpochCycleSeconds) && warmup.EpochCycleSeconds > 0
            ? std::min(
                warmup.EpochCycleSeconds,
                (IsAutomaticBufferDurationEnabled(DynamicSpec_->InputBuffer) || IsAutomaticBufferDurationEnabled(DynamicSpec_->OutputBuffer))
                    ? std::max(DynamicSpec_->InputBuffer->MaxDuration.SecondsFloat(), DynamicSpec_->OutputBuffer->MaxDuration.SecondsFloat())
                    : DynamicSpec_->InputBuffer->MaxDuration.SecondsFloat())
            : 0.0;
        const double epochSeconds = std::max(epochCycleSeconds, DynamicSpec_->ManagePeriod.SecondsFloat());
        if (epochCycleSeconds > 0) {
            jobState.InputEpochCycleTracker->RecordCycle(TDuration::Seconds(epochCycleSeconds));
            jobState.SmoothedEpochCycleSeconds = epochCycleSeconds;
        }
        auto seedIssuance = [&] (
            TIssuanceState& issuance,
            TSideState& sideState,
            const TStreamId& streamId,
            double demand,
            const TDynamicBufferStateManagerSpec::TOneSideBufferSpecPtr& spec,
            bool isInput) {
            // The guard also rejects NaN from a hand-corrupted persisted warmup.
            if (!(demand > 0) || !std::isfinite(demand)) {
                return;
            }
            const i64 jobLimit = std::max<i64>(spec->JobGuarantee, spec->JobLimit);
            issuance.Headroom = static_cast<i64>(std::min<double>(
                DynamicSpec_->V2GainEpochs * demand * std::min(epochSeconds, ComputeBufferDurationSeconds(spec, FindDurationEstimate(streamId, jobState.ComputationId, isInput))),
                static_cast<double>(jobLimit)));
            issuance.LastProbeDemand = demand;
            issuance.SeedDemand = demand;
            issuance.SmoothedDemand = demand;
            // Publish into the slot GetJobWarmup reads: a commit landing before
            // the first manage tick must not see an empty warmup and overwrite
            // the persisted one.
            if (auto* streamData = sideState.Streams.FindPtr(streamId)) {
                streamData->LimitUsageState->SetEstimatedInflatedSpeed(demand);
            }
        };
        for (auto& [streamId, issuance] : jobState.InputIssuance) {
            seedIssuance(issuance, jobState.Input, streamId, GetOrDefault(warmup.InputSpeeds, streamId, 0.0), DynamicSpec_->InputBuffer, /*isInput*/ true);
        }
        for (auto& [streamId, issuance] : jobState.OutputIssuance) {
            seedIssuance(issuance, jobState.Output, streamId, GetOrDefault(warmup.OutputSpeeds, streamId, 0.0), DynamicSpec_->OutputBuffer, /*isInput*/ false);
        }
    }

    void RemoveJob(TJobId jobId) override
    {
        auto guard = Guard(Lock_);

        EraseOrCrash(JobIdToState_, jobId);
    }

    void Reconfigure(
        TDynamicBufferStateManagerSpecPtr dynamicSpec,
        TStreamBufferDurationSnapshotPtr durationSnapshot) override
    {
        // Destroyed after the guard is released.
        TBufferDiagnosticsPtr replacedDiagnostics;
        auto guard = Guard(Lock_);

        std::swap(DurationSnapshot_, durationSnapshot);

        if (AreNodesEqual(ConvertToNode(DynamicSpec_), ConvertToNode(dynamicSpec))) {
            return;
        }

        std::swap(DynamicSpec_, dynamicSpec);
        BufferManagementExecutor_->SetPeriod(DynamicSpec_->ManagePeriod);

        if (DynamicSpec_->EnableV2 != dynamicSpec->EnableV2) {
            // A stale IssuedLimit from a previous v2 period would defeat the
            // publication hysteresis after re-enabling; start the issuance fresh.
            for (auto& [jobId, jobState] : JobIdToState_) {
                jobState.InputIssuance.clear();
                jobState.OutputIssuance.clear();
            }
        }

        if (!DynamicSpec_->EnableOrchidDiagnostics) {
            replacedDiagnostics = Diagnostics_.Exchange(nullptr);
        }

        auto demandWindow = DynamicSpec_->DemandWindow;
        for (auto& [jobId, jobState] : JobIdToState_) {
            for (auto& [streamId, streamData] : jobState.Input.Streams) {
                streamData.LimitUsageState->SetDiagnosticsEnabled(DynamicSpec_->EnableOrchidDiagnostics);
                streamData.LimitUsageState->SetDemandBytes(std::nullopt);
                streamData.OfferedRateEstimator->SetWindow(demandWindow);
                streamData.PushDemand.SetWindow(demandWindow);
                streamData.RawBytesRate.SetWindow(demandWindow);
            }
            for (auto& [streamId, streamData] : jobState.Output.Streams) {
                streamData.LimitUsageState->SetDemandBytes(std::nullopt);
                streamData.PushDemand.SetWindow(demandWindow);
                streamData.RawBytesRate.SetWindow(demandWindow);
                streamData.ProducedInflatedBytesRate->SetWindow(demandWindow);
            }
        }
    }

    void UpdateMessageTransferingInfo(TMessageTransferingInfoPtr messageTransferingInfo) override
    {
        YT_VERIFY(messageTransferingInfo);

        auto guard = Guard(Lock_);
        MessageTransferingInfo_ = std::move(messageTransferingInfo);
    }

    void ManageBuffers() override
    {
        // Destroyed after the guard is released.
        TBufferDiagnosticsPtr replacedDiagnostics;
        auto guard = Guard(Lock_);

        auto newDiagnostics = [&] (TInstant now) {
            auto diagnostics = New<TBufferDiagnostics>();
            diagnostics->ManageInstant = now;
            diagnostics->EnableV2 = DynamicSpec_->EnableV2;
            diagnostics->InputPool.EffectivePool = EffectiveFairSharePool(DynamicSpec_->InputBuffer);
            diagnostics->OutputPool.EffectivePool = EffectiveFairSharePool(DynamicSpec_->OutputBuffer);
            return diagnostics;
        };

        if (JobIdToState_.empty()) {
            UpdatePoolCapacityGauges();
            if (DynamicSpec_->EnableOrchidDiagnostics) {
                replacedDiagnostics = Diagnostics_.Exchange(newDiagnostics(TimeProvider_()));
            }

            return;
        }
        // The tick is not idempotent (peaks are read-and-reset), so a second run
        // at the same instant would zero the usage the first one consumed.
        auto now = TimeProvider_();
        if (LastManageInstant_ && now <= *LastManageInstant_) {
            return;
        }
        LastManageInstant_ = now;
        auto diagnostics = DynamicSpec_->EnableOrchidDiagnostics ? newDiagnostics(now) : nullptr;
        ApplyFairShareStrategyToBuffers(guard, diagnostics.Get());
        if (diagnostics) {
            replacedDiagnostics = Diagnostics_.Exchange(std::move(diagnostics));
        }
    }

    TBufferDiagnosticsPtr GetDiagnostics() override
    {
        return Diagnostics_.Acquire();
    }

private:
    const TStreamBufferDurationEstimate* FindDurationEstimate(
        const TStreamId& streamId,
        const TComputationId& computationId,
        bool isInput) const
    {
        YT_ASSERT_SPINLOCK_AFFINITY(Lock_);

        if (!DurationSnapshot_) {
            return nullptr;
        }

        return isInput
            ? DurationSnapshot_->InputDurations.FindPtr(computationId)
            : DurationSnapshot_->Streams.FindPtr(streamId);
    }

    void UpdatePoolCapacityGauges()
    {
        InputCapacityGauge_.Update(DynamicSpec_->EnableV2 ? EffectiveFairSharePool(DynamicSpec_->InputBuffer) : 0);
        OutputCapacityGauge_.Update(DynamicSpec_->EnableV2 ? EffectiveFairSharePool(DynamicSpec_->OutputBuffer) : 0);
    }

    std::optional<double> GetOverrideLimit(const TDynamicBufferStateManagerSpec::TOneSideBufferSpecPtr& parameters, const TComputationId& computationId, const TStreamId& streamId)
    {
        if (auto it = parameters->JobOverrides.find(computationId); it != parameters->JobOverrides.end()) {
            if (auto streamIt = it->second.find(streamId); streamIt != it->second.end()) {
                return streamIt->second;
            }
        }
        return std::nullopt;
    }

    //! The side's base pool, replaced by the worker-group overrides: a worker in
    //! several listed groups takes the max (the pool reflects the memory this
    //! worker actually has). Requires #Lock_.
    i64 EffectiveFairSharePool(const TDynamicBufferStateManagerSpec::TOneSideBufferSpecPtr& side)
    {
        std::optional<i64> best;
        for (const auto& group : WorkerGroups_) {
            if (auto it = side->WorkerGroupFairSharePoolOverrides.find(group); it != side->WorkerGroupFairSharePoolOverrides.end()) {
                best = std::max<i64>(best.value_or(it->second), it->second);
            }
        }
        return best.value_or(side->FairSharePool);
    }

    double ComputeLimit(const TDynamicBufferStateManagerSpec::TOneSideBufferSpecPtr& parameters, double demand, double totalDemand, std::optional<double> overrideLimit)
    {
        if (overrideLimit.has_value()) {
            return *overrideLimit;
        }
        return std::min<double>(
            std::min<double>(
                std::max(parameters->JobGuarantee, parameters->JobLimit),
                parameters->JobGuarantee + parameters->MaxDuration.SecondsFloat() * demand),
            parameters->JobGuarantee + static_cast<double>(EffectiveFairSharePool(parameters)) * demand / totalDemand);
    }

    void ApplyFairShareStrategyToBuffers(TGuard<TSpinLock>& /*guard*/, TBufferDiagnostics* diagnostics)
    {
        auto now = TimeProvider_();
        auto baselineDemand = [&] (const TStreamId& streamId, const TComputationId& computationId, i64 inflationPerMessage) {
            const auto& speeds = MessageTransferingInfo_->SpeedStatistics.StreamSpeed1d;
            auto it = speeds.find(streamId);
            if (it == speeds.end()) {
                return 0.0;
            }
            i64 partitionCount = JobDirectory_->GetPartitionCount(computationId);
            if (partitionCount <= 0) {
                return 0.0;
            }
            return (it->second.ProcessedBytesPerSecond + it->second.ProcessedMessagesPerSecond * static_cast<double>(inflationPerMessage)) / partitionCount;
        };

        struct TStreamMeasurements
        {
            TStreamData* StreamData = nullptr;
            std::optional<double> OverrideLimit;
            double InflatedDrainedTotal = 0;
            double Baseline = 0;
            double OfferedRate = 0;
            double V1Demand = 0;
            double PeakInflightBytes = 0;
            //! Current in-flight snapshot, NOT the peak: peaks of different
            //! streams are not simultaneous, so summing them over-counts the pool
            //! (a burst that filled and drained within one tick would keep its
            //! peak bytes charged) and starves small streams; the snapshot also
            //! stays visible for a stream whose buffer saw no Update() at all.
            double UsedInflatedBytes = 0;
            double PendingInflatedBytes = 0;
            bool HasBacklog = false;
        };

        std::vector<TStreamPlan> plans;
        plans.reserve(JobIdToState_.size() * 4);

        double totalInputDemand = 1;
        double totalOutputDemand = 1;

        // Phase A: per-stream accounting and sensors (identical for v1 and v2).
        auto computeMeasurements = [&] (TSideState& side,
            const TDynamicBufferStateManagerSpec::TOneSideBufferSpecPtr& spec,
            const TComputationId& computationId,
            bool isInput) {
            i64 inflationPerMessage = SideInflation(isInput);
            THashMap<TStreamId, TStreamMeasurements> measurements;
            for (auto& [streamId, streamData] : side.Streams) {
                auto usage = streamData.LimitUsageState->Read();
                i64 inflatedTotal = usage.CumulativeByteOut + usage.CumulativeCountOut * inflationPerMessage;
                streamData.PushDemand.Update(static_cast<double>(inflatedTotal), now);
                streamData.RawBytesRate.Update(
                    static_cast<double>(isInput ? usage.CumulativeByteOut : usage.CumulativeByteIn),
                    now);
                if (!isInput) {
                    streamData.ProducedInflatedBytesRate->Update(
                        static_cast<double>(usage.CumulativeByteIn) + usage.CumulativeCountIn * inflationPerMessage,
                        now);
                }
                double measured = streamData.PushDemand.GetLastRate().value_or(0.0);
                double baseline = baselineDemand(streamId, computationId, inflationPerMessage);
                double demand = std::max(measured, baseline);
                i64 inflightCount = usage.CumulativeCountIn - usage.CumulativeCountOut;
                i64 inflatedSize = usage.GetInflatedInflightBytes(inflationPerMessage);
                streamData.RegisteredBytesCounter.Increment(usage.CumulativeByteIn - streamData.LastReportedUsage.CumulativeByteIn);
                streamData.UnregisteredBytesCounter.Increment(usage.CumulativeByteOut - streamData.LastReportedUsage.CumulativeByteOut);
                streamData.RegisteredCountCounter.Increment(usage.CumulativeCountIn - streamData.LastReportedUsage.CumulativeCountIn);
                streamData.UnregisteredCountCounter.Increment(usage.CumulativeCountOut - streamData.LastReportedUsage.CumulativeCountOut);
                streamData.LastReportedUsage = usage;
                streamData.SizeGauge.Update(inflatedSize);
                streamData.MessageCountGauge.Update(inflightCount);
                streamData.PendingInflatedBytesGauge.Update(usage.PendingInflatedBytes);
                streamData.MeasuredDemandGauge.Update(measured);
                streamData.BaselineDemandGauge.Update(baseline);
                streamData.LimitUsageState->SetEstimatedInflatedSpeed(demand);
                i64 maxInflightBytes = streamData.LimitUsageState->ReadAndResetMaxInflatedInflightBytes();
                i64 currentLimit = streamData.LimitUsageState->GetLimitBytes();
                streamData.UtilizationGauge.Update(
                    currentLimit > 0 ? static_cast<double>(maxInflightBytes) / static_cast<double>(currentLimit) : 0.0);
                measurements[streamId] = TStreamMeasurements{
                    .StreamData = &streamData,
                    .OverrideLimit = GetOverrideLimit(spec, computationId, streamId),
                    .InflatedDrainedTotal = static_cast<double>(inflatedTotal),
                    .Baseline = baseline,
                    .OfferedRate = streamData.LimitUsageState->GetOfferedInflatedBytesPerSecond(),
                    .V1Demand = demand,
                    .PeakInflightBytes = static_cast<double>(maxInflightBytes),
                    .UsedInflatedBytes = static_cast<double>(inflatedSize),
                    .PendingInflatedBytes = static_cast<double>(usage.PendingInflatedBytes),
                    // Output buffers always count as backlogged: the producer side
                    // cannot see the store, releasing to zero would stall the epoch.
                    .HasBacklog = !isInput || usage.PendingInflatedBytes > 0 || inflatedSize > 0,
                };
            }
            return measurements;
        };

        // Phase B: assemble per-stream limit plans.
        //! Returns the planned demand of the stream.
        auto planStream = [&] (
            const TStreamId& streamId,
            const TComputationId& computationId,
            TStreamMeasurements& streamMeasurements,
            TIssuanceState* issuance,
            const TDynamicBufferStateManagerSpec::TOneSideBufferSpecPtr& spec,
            bool isInput,
            double epochCycleSeconds,
            double* totalDemand,
            TBufferStreamDiagnostics* streamDiagnostics) -> double {
            // Distrust guard: the measured cycle never acts beyond the configured
            // buffered-time cap of this side.
            const auto* estimate = FindDurationEstimate(streamId, computationId, isInput);
            const bool automaticApplied = issuance && IsAutomaticBufferDurationEnabled(spec) && estimate;
            const double maxDurationSeconds = issuance
                ? ComputeBufferDurationSeconds(spec, estimate)
                : spec->MaxDuration.SecondsFloat();
            epochCycleSeconds = std::min(epochCycleSeconds, maxDurationSeconds);
            double demand = streamMeasurements.V1Demand;
            std::optional<double> maxDrainRate;
            if (issuance) {
                issuance->MaxDrainRate.SetBucketCount(DynamicSpec_->MaxRateEstimatorBuckets);
                issuance->MaxDrainRate.Update(streamMeasurements.InflatedDrainedTotal, now, TDuration::Seconds(epochCycleSeconds));
                maxDrainRate = issuance->MaxDrainRate.GetMaxRate();
                if (maxDrainRate.value_or(0.0) > 0) {
                    issuance->SeedDemand = 0;
                }
                demand = std::max({
                    maxDrainRate.value_or(0.0),
                    streamMeasurements.Baseline,
                    DynamicSpec_->V2UseOfferedRate ? streamMeasurements.OfferedRate : 0.0,
                    issuance->SeedDemand,
                });
            }
            if (issuance) {
                // The persisted warmup must carry the sizing v2 actually uses,
                // not the phase-A EMA (which decays between bursty drains) — but
                // smoothed, so a converged pipeline stops producing state writes.
                const double alpha = std::min(
                    1.0,
                    DynamicSpec_->ManagePeriod.SecondsFloat() / std::max(DynamicSpec_->DemandWindow.SecondsFloat(), 1.0));
                issuance->SmoothedDemand += (demand - issuance->SmoothedDemand) * alpha;
                streamMeasurements.StreamData->LimitUsageState->SetEstimatedInflatedSpeed(issuance->SmoothedDemand);
            }
            if (!streamMeasurements.OverrideLimit.has_value()) {
                *totalDemand += demand;
            }

            if (streamDiagnostics) {
                streamDiagnostics->MeasuredDemand = streamMeasurements.StreamData->PushDemand.GetLastRate().value_or(0.0);
                if (isInput) {
                    streamDiagnostics->BaselineDemand = streamMeasurements.Baseline;
                    streamDiagnostics->InputBuffer = streamMeasurements.StreamData->LimitUsageState->ReadInputBufferDiagnostics();
                }

                streamDiagnostics->OfferedRate = streamMeasurements.OfferedRate;
                streamDiagnostics->Demand = demand;
                if (issuance) {
                    streamDiagnostics->MaxDrainRate = maxDrainRate;
                    streamDiagnostics->MaxDrainRateFilledBucketCount = issuance->MaxDrainRate.GetFilledBucketCount();
                    streamDiagnostics->SeedDemand = issuance->SeedDemand;
                    streamDiagnostics->SmoothedDemand = issuance->SmoothedDemand;
                }
            }

            plans.push_back({
                .StreamData = streamMeasurements.StreamData,
                .Issuance = issuance,
                .Spec = &spec,
                .Demand = demand,
                .OverrideLimit = streamMeasurements.OverrideLimit,
                .TotalDemand = totalDemand,
                .IsInput = isInput,
                .HasBacklog = streamMeasurements.HasBacklog,
                .PeakInflightBytes = streamMeasurements.PeakInflightBytes,
                .UsedInflatedBytes = streamMeasurements.UsedInflatedBytes,
                .PendingInflatedBytes = streamMeasurements.PendingInflatedBytes,
                .EpochCycleSeconds = epochCycleSeconds,
                .MaxDurationSeconds = maxDurationSeconds,
                .AutomaticDurationApplied = automaticApplied,
                .Diagnostics = streamDiagnostics,
            });
            return demand;
        };

        const double managePeriodSeconds = DynamicSpec_->ManagePeriod.SecondsFloat();
        if (diagnostics) {
            diagnostics->Jobs.reserve(JobIdToState_.size());
        }

        for (auto& [jobId, jobState] : JobIdToState_) {
            TJobBufferDiagnostics* jobDiagnostics = nullptr;
            if (diagnostics) {
                jobDiagnostics = &diagnostics->Jobs[jobId];
                jobDiagnostics->ComputationId = jobState.ComputationId;
                jobDiagnostics->InputStreams.reserve(jobState.Input.Streams.size());
                jobDiagnostics->OutputStreams.reserve(jobState.Output.Streams.size());
            }

            jobState.InputEpochCycleTracker->SetWindow(DynamicSpec_->EpochCycleWindowSamples);
            double epochCycleSeconds = managePeriodSeconds;
            auto medianCycle = jobState.InputEpochCycleTracker->GetMedianCycle();
            if (medianCycle) {
                epochCycleSeconds = std::max(epochCycleSeconds, medianCycle->SecondsFloat());
                jobState.EpochCycleGauge.Update(medianCycle->SecondsFloat());
                const double alpha = std::min(
                    1.0,
                    DynamicSpec_->ManagePeriod.SecondsFloat() / std::max(DynamicSpec_->DemandWindow.SecondsFloat(), 1.0));
                jobState.SmoothedEpochCycleSeconds = jobState.SmoothedEpochCycleSeconds > 0
                    ? jobState.SmoothedEpochCycleSeconds + (medianCycle->SecondsFloat() - jobState.SmoothedEpochCycleSeconds) * alpha
                    : medianCycle->SecondsFloat();
            }

            auto inputMeasurements = computeMeasurements(jobState.Input, DynamicSpec_->InputBuffer, jobState.ComputationId, /*isInput*/ true);
            auto outputMeasurements = computeMeasurements(jobState.Output, DynamicSpec_->OutputBuffer, jobState.ComputationId, /*isInput*/ false);

            double jobInputDemand = 0;
            for (auto& [streamId, streamMeasurements] : inputMeasurements) {
                auto* issuance = DynamicSpec_->EnableV2 ? &jobState.InputIssuance[streamId] : nullptr;
                auto* streamDiagnostics = jobDiagnostics ? &jobDiagnostics->InputStreams[streamId] : nullptr;
                jobInputDemand += planStream(streamId, jobState.ComputationId, streamMeasurements, issuance, DynamicSpec_->InputBuffer, /*isInput*/ true, epochCycleSeconds, &totalInputDemand, streamDiagnostics);
            }

            double totalInputRawRate = 0;
            double totalInputInflatedRate = 0;
            for (auto& [streamId, streamData] : jobState.Input.Streams) {
                totalInputRawRate += streamData.RawBytesRate.GetLastRate().value_or(0.0);
                totalInputInflatedRate += streamData.PushDemand.GetLastRate().value_or(0.0);
            }

            if (jobDiagnostics) {
                jobDiagnostics->MedianEpochCycleSeconds = medianCycle
                    ? std::optional(medianCycle->SecondsFloat())
                    : std::nullopt;
                jobDiagnostics->SmoothedEpochCycleSeconds = jobState.SmoothedEpochCycleSeconds;
                jobDiagnostics->InputDemand = jobInputDemand;
                jobDiagnostics->InputInflatedRate = totalInputInflatedRate;
            }

            for (auto& [streamId, streamMeasurements] : outputMeasurements) {
                auto* issuance = DynamicSpec_->EnableV2 ? &jobState.OutputIssuance[streamId] : nullptr;
                auto* streamDiagnostics = jobDiagnostics ? &jobDiagnostics->OutputStreams[streamId] : nullptr;
                if (streamDiagnostics) {
                    streamDiagnostics->BaselineDemand = streamMeasurements.Baseline;
                }

                if (issuance) {
                    // Local fast path: the stream's demand follows the job's CURRENT
                    // input demand through its measured production ratio, so an input
                    // speedup (or a cold input backlog) opens the output budget in
                    // the same tick, one epoch before the drain can show it.
                    double producedInflatedRate = streamMeasurements.StreamData->ProducedInflatedBytesRate->GetLastRate().value_or(0.0);
                    // The cap only guards against a degenerate ratio when the input
                    // rate measurement is vanishingly small.
                    double ratio = totalInputInflatedRate > 0
                        ? std::min(producedInflatedRate / totalInputInflatedRate, MaxSaneIORatio)
                        : 0.0;
                    streamMeasurements.Baseline = std::max(streamMeasurements.Baseline, ratio * jobInputDemand);
                    if (streamDiagnostics) {
                        streamDiagnostics->IORatio = ratio;
                        streamDiagnostics->FastPathDemand = ratio * jobInputDemand;
                    }
                }
                // The output side reuses the INPUT epoch cycle as a proxy (the
                // output drain cycle is a different downstream process): it only
                // raises the BDP floor. Resident-driven probing is separately
                // bounded by a share of the worker pool, so precision is not critical.
                planStream(streamId, jobState.ComputationId, streamMeasurements, issuance, DynamicSpec_->OutputBuffer, /*isInput*/ false, epochCycleSeconds, &totalOutputDemand, streamDiagnostics);
            }

            for (auto& [streamId, streamData] : jobState.Output.Streams) {
                double producedRawRate = streamData.RawBytesRate.GetLastRate().value_or(0.0);
                streamData.IORatioGauge.Update(totalInputRawRate > 0 ? producedRawRate / totalInputRawRate : 0.0);
            }
        }

        if (diagnostics) {
            diagnostics->InputPool.TotalDemand = totalInputDemand;
            diagnostics->OutputPool.TotalDemand = totalOutputDemand;
        }

        if (!DynamicSpec_->EnableV2) {
            UpdatePoolCapacityGauges();
            for (const auto& entry : plans) {
                entry.StreamData->LimitUsageState->SetDemandBytes(std::nullopt);
                entry.StreamData->DemandGauge.Update(0);
                i64 newLimit = static_cast<i64>(ComputeLimit(*entry.Spec, entry.Demand, *entry.TotalDemand, entry.OverrideLimit));
                entry.StreamData->LimitUsageState->SetLimitBytes(newLimit);
                entry.StreamData->LimitBytesGauge.Update(newLimit);
                if (entry.Diagnostics) {
                    FillPlanDiagnostics(entry);
                    entry.Diagnostics->FinalWantedLimit = newLimit;
                    entry.Diagnostics->Published = true;
                    entry.Diagnostics->IssuedLimit = newLimit;
                }
            }
            return;
        }
        ApplyV2Issuance(plans, diagnostics);
    }

    void ApplyV2Issuance(std::vector<TStreamPlan>& plans, TBufferDiagnostics* diagnostics)
    {
        const i64 floor = DynamicSpec_->V2Floor;
        const double gainEpochs = DynamicSpec_->V2GainEpochs;
        const double growth = DynamicSpec_->V2HeadroomGrowthFactor;
        const double highUtilization = DynamicSpec_->V2HighUtilizationThreshold;
        const double publishThreshold = DynamicSpec_->V2PublishThreshold;

        const std::array<double, 2> fullPoolBySide = {
            static_cast<double>(EffectiveFairSharePool(DynamicSpec_->InputBuffer)),
            static_cast<double>(EffectiveFairSharePool(DynamicSpec_->OutputBuffer)),
        };
        auto isProbingOutput = [] (const TStreamPlan& entry) {
            return !entry.IsInput &&
                !entry.AutomaticDurationApplied &&
                !entry.OverrideLimit.has_value() &&
                std::max(entry.PeakInflightBytes, entry.UsedInflatedBytes) > 0;
        };
        i64 outputProbeStreamCount = 0;
        for (const auto& entry : plans) {
            if (isProbingOutput(entry)) {
                ++outputProbeStreamCount;
            }
        }

        // Pass 1: per-stream wanted limit = max(used peak + headroom, demandFloor)
        // clamped to [streamFloor, min(jobLimit, drainCap)].
        std::array<double, 2> demandBackedWantedTotalBySide = {0.0, 0.0};
        // In-flight bytes already committed per side: non-evictable, so a stream's
        // limit may not exceed the pool room the other streams' in-flight leaves,
        // except for the job guarantee granted on top of the pool.
        std::array<double, 2> usedBySide = {0.0, 0.0};
        for (auto& entry : plans) {
            auto& issuance = *entry.Issuance;
            const i64 jobLimit = std::max<i64>((*entry.Spec)->JobGuarantee, (*entry.Spec)->JobLimit);

            i64 demandFloor = static_cast<i64>(std::min<double>(
                gainEpochs * entry.Demand * entry.EpochCycleSeconds,
                static_cast<double>(jobLimit)));
            const size_t side = entry.IsInput ? 0 : 1;
            // Sparse outputs keep probing across acknowledgement cycles. Limit
            // their speculative aggregate to half the output pool, leaving the
            // other half available for measured demand and newly arriving jobs.
            const double fairShareProbe = isProbingOutput(entry) && outputProbeStreamCount > 0
                ? fullPoolBySide[side] / (2 * outputProbeStreamCount)
                : 0.0;
            const i64 demandDrainCap = static_cast<i64>(std::min<double>(
                static_cast<double>(jobLimit),
                std::max(
                    entry.Demand * entry.MaxDurationSeconds,
                    entry.PendingInflatedBytes)));
            const i64 drainCap = static_cast<i64>(std::min<double>(
                static_cast<double>(jobLimit),
                std::max<double>(demandDrainCap, fairShareProbe)));
            i64 streamFloor = entry.HasBacklog ? std::min<i64>(floor, jobLimit) : 0;

            const i64 issuedPrev = issuance.IssuedLimit >= 0
                ? issuance.IssuedLimit
                : entry.StreamData->LimitUsageState->GetLimitBytes();
            // The peak resets when read: a stream whose job produced no usage
            // updates this tick (e.g. blocked on a stalled downstream) reads as
            // 0 while its bytes are still resident — the sizing must not
            // collapse below them.
            const double activeBytes = std::max(entry.PeakInflightBytes, entry.UsedInflatedBytes);
            const double utilization = activeBytes / std::max<double>(issuedPrev, 1.0);
            if (entry.Diagnostics) {
                entry.Diagnostics->ActiveBytes = activeBytes;
                entry.Diagnostics->Utilization = utilization;
                entry.Diagnostics->DemandFloor = demandFloor;
                entry.Diagnostics->DemandDrainCap = demandDrainCap;
                entry.Diagnostics->FairShareProbe = fairShareProbe;
                entry.Diagnostics->DrainCap = drainCap;
                entry.Diagnostics->StreamFloor = streamFloor;
            }

            if (utilization > highUtilization) {
                // Grow while the sender announces more backlog than the current
                // headroom, an output's resident bytes exceed its current headroom,
                // or grants demonstrably convert into drain-rate growth.
                if (entry.PendingInflatedBytes > static_cast<double>(issuance.Headroom) ||
                    (!entry.IsInput && activeBytes > static_cast<double>(issuance.Headroom)) ||
                    entry.Demand > issuance.LastProbeDemand * 1.25 ||
                    issuance.LastProbeDemand == 0)
                {
                    issuance.Headroom = static_cast<i64>(std::max<double>(issuance.Headroom, floor) * growth);
                    issuance.LastProbeDemand = std::max(entry.Demand, 1.0);
                }
            } else if (utilization < highUtilization / 2) {
                issuance.Headroom = static_cast<i64>(issuance.Headroom / growth);
                issuance.LastProbeDemand = std::min(issuance.LastProbeDemand, entry.Demand);
            }
            // std::min guards std::clamp against lo > hi when a misconfigured
            // V2Floor exceeds this side's jobLimit (as streamFloor does below).
            issuance.Headroom = std::clamp<i64>(issuance.Headroom, std::min<i64>(floor, jobLimit), jobLimit);

            // The measured-demand demandFloor is a floor-raiser, not a cap: capping by it
            // would be self-confirming (a limit set from measurements taken under
            // that same limit can never discover growth) — headroom above the used
            // peak is what probes beyond it.
            if (entry.OverrideLimit.has_value()) {
                // Overrides win outright, as in the v1 formula: no clamps, no probing.
                entry.WantedLimit = static_cast<i64>(*entry.OverrideLimit);
                if (entry.Diagnostics) {
                    entry.Diagnostics->LimitDecision = EBufferLimitDecision::Override;
                }
            } else if (!entry.HasBacklog) {
                // No pending data and nothing in flight: hold no pool reservation.
                entry.WantedLimit = 0;
                if (entry.Diagnostics) {
                    entry.Diagnostics->LimitDecision = EBufferLimitDecision::NoBacklog;
                }
            } else {
                const i64 usedPlusHeadroom = static_cast<i64>(activeBytes) + issuance.Headroom;
                const i64 unclamped = std::max<i64>(usedPlusHeadroom, demandFloor);
                const i64 upperBound = std::min(jobLimit, std::max(drainCap, streamFloor));
                entry.WantedLimit = std::clamp<i64>(unclamped, streamFloor, upperBound);
                if (entry.Diagnostics) {
                    if (unclamped > upperBound) {
                        entry.Diagnostics->LimitDecision = drainCap >= streamFloor
                            ? EBufferLimitDecision::DrainCap
                            : EBufferLimitDecision::StreamFloor;
                    } else if (unclamped < streamFloor) {
                        entry.Diagnostics->LimitDecision = EBufferLimitDecision::StreamFloor;
                    } else {
                        entry.Diagnostics->LimitDecision = demandFloor > usedPlusHeadroom
                            ? EBufferLimitDecision::DemandFloor
                            : EBufferLimitDecision::UsedPlusHeadroom;
                    }
                }
            }
            // Overrides live entirely outside the pool budget (v1 semantics):
            // neither their paper-sized limits nor their resident in-flight count
            // against the fair share — an overridden latency-bound writer
            // legitimately holds gigabytes, and charging that against the pool
            // starves every fair-share neighbour on the worker. The operator
            // budgets override memory on top of the pool, as v1 always did.
            if (!entry.OverrideLimit.has_value()) {
                entry.DemandBackedWantedLimit = std::min<i64>(
                    entry.WantedLimit,
                    std::max(demandDrainCap, streamFloor));
                usedBySide[side] += entry.UsedInflatedBytes;
                demandBackedWantedTotalBySide[side] += static_cast<double>(entry.DemandBackedWantedLimit);
            }
            auto demand = entry.OverrideLimit
                ? std::nullopt
                : std::optional<i64>(entry.DemandBackedWantedLimit);
            entry.StreamData->LimitUsageState->SetDemandBytes(demand);
            entry.StreamData->DemandGauge.Update(demand.value_or(0));
        }
        UpdatePoolCapacityGauges();

        std::array<double, 2> demandBackedScale{};
        for (size_t side = 0; side < fullPoolBySide.size(); ++side) {
            const double demandBackedTotal = demandBackedWantedTotalBySide[side];
            // An oversubscribed pool may scale a stream below V2Floor, but not
            // below the job guarantee granted on top of the pool in pass 2.
            demandBackedScale[side] = demandBackedTotal > fullPoolBySide[side]
                ? fullPoolBySide[side] / demandBackedTotal
                : 1.0;
        }
        const double outputRemainingPool = std::max(
            fullPoolBySide[1] - demandBackedWantedTotalBySide[1],
            0.0);

        double outputSpeculativeResident = 0.0;
        double outputSpeculativeGrowthWanted = 0.0;
        for (auto& entry : plans) {
            if (entry.IsInput || entry.OverrideLimit.has_value()) {
                continue;
            }

            const double demandBackedIssued =
                entry.DemandBackedWantedLimit * demandBackedScale[1];
            entry.SpeculativeResident = std::max(
                entry.UsedInflatedBytes - demandBackedIssued,
                0.0);
            const double speculativeWanted =
                entry.WantedLimit - entry.DemandBackedWantedLimit;
            outputSpeculativeResident += entry.SpeculativeResident;
            outputSpeculativeGrowthWanted += std::max(
                speculativeWanted - entry.SpeculativeResident,
                0.0);
        }

        // Resident bytes cannot be evicted when a later output reduces the equal
        // probe share. Charge them to the speculative half before admitting more.
        const double outputSpeculativeRoom = std::max(
            fullPoolBySide[1] / 2 - outputSpeculativeResident,
            0.0);
        const double outputSpeculativeGrowthScale =
            outputSpeculativeGrowthWanted > outputSpeculativeRoom
            ? outputSpeculativeRoom / outputSpeculativeGrowthWanted
            : 1.0;

        double outputSpeculativeWantedTotal = 0.0;
        for (auto& entry : plans) {
            if (entry.IsInput || entry.OverrideLimit.has_value()) {
                continue;
            }

            const double speculativeWanted =
                entry.WantedLimit - entry.DemandBackedWantedLimit;
            entry.ResidentAwareSpeculativeWantedLimit =
                std::min(speculativeWanted, entry.SpeculativeResident) +
                std::max(speculativeWanted - entry.SpeculativeResident, 0.0) *
                    outputSpeculativeGrowthScale;
            outputSpeculativeWantedTotal += entry.ResidentAwareSpeculativeWantedLimit;
        }

        const double outputSpeculativeScale = outputSpeculativeWantedTotal > outputRemainingPool
            ? outputRemainingPool / outputSpeculativeWantedTotal
            : 1.0;

        if (diagnostics) {
            for (int side = 0; side < std::ssize(fullPoolBySide); ++side) {
                auto& pool = side == 0 ? diagnostics->InputPool : diagnostics->OutputPool;
                pool.DemandBackedTotal = demandBackedWantedTotalBySide[side];
                pool.UsedTotal = usedBySide[side];
                pool.DemandBackedScale = demandBackedScale[side];
            }

            auto& outputPool = diagnostics->OutputPool;
            outputPool.SpeculativeResident = outputSpeculativeResident;
            outputPool.SpeculativeGrowthWanted = outputSpeculativeGrowthWanted;
            outputPool.SpeculativeRoom = outputSpeculativeRoom;
            outputPool.SpeculativeGrowthScale = outputSpeculativeGrowthScale;
            outputPool.RemainingPool = outputRemainingPool;
            outputPool.SpeculativeWantedTotal = outputSpeculativeWantedTotal;
            outputPool.SpeculativeScale = outputSpeculativeScale;
        }

        // Pass 2: allocate demand-backed limits before speculative output probes,
        // enforce the side pools, lift to the job guarantee, then publish with
        // hysteresis.
        for (auto& entry : plans) {
            auto& issuance = *entry.Issuance;
            const size_t side = entry.IsInput ? 0 : 1;
            i64 wanted = entry.WantedLimit;
            if (!entry.OverrideLimit.has_value()) {
                double scaledWanted = entry.DemandBackedWantedLimit * demandBackedScale[side];
                if (!entry.IsInput) {
                    scaledWanted += entry.ResidentAwareSpeculativeWantedLimit * outputSpeculativeScale;
                }
                wanted = static_cast<i64>(scaledWanted);
                const double speculativeWanted =
                    entry.WantedLimit - entry.DemandBackedWantedLimit;
                if (entry.Diagnostics && wanted < entry.WantedLimit) {
                    if (demandBackedScale[side] < 1.0) {
                        entry.Diagnostics->LimitDecision = EBufferLimitDecision::DemandBackedScale;
                    } else if (!entry.IsInput &&
                        (outputSpeculativeScale < 1.0 || entry.ResidentAwareSpeculativeWantedLimit < speculativeWanted))
                    {
                        entry.Diagnostics->LimitDecision = EBufferLimitDecision::SpeculativeScale;
                    }
                }

                // Bound Σused (not just Σissued) by the pool: a stream stuck holding
                // in-flight it cannot drain must not let its neighbours admit on top
                // of it. This caps growth above the job guarantee to the room the
                // others' in-flight leaves; the transient overshoot is then one
                // admission round, not a pool share.
                const double poolRoom = fullPoolBySide[side] - (usedBySide[side] - entry.UsedInflatedBytes);
                if (const i64 poolBound = std::max<i64>(static_cast<i64>(poolRoom), 0); poolBound < wanted) {
                    wanted = poolBound;
                    if (entry.Diagnostics) {
                        entry.Diagnostics->LimitDecision = EBufferLimitDecision::PoolRoom;
                    }
                }

                if (entry.Diagnostics) {
                    entry.Diagnostics->DemandBackedScale = demandBackedScale[side];
                    entry.Diagnostics->SpeculativeScale = entry.IsInput ? 1.0 : outputSpeculativeScale;
                    entry.Diagnostics->PoolRoom = poolRoom;
                }

                if (!entry.IsInput &&
                    speculativeWanted > entry.SpeculativeResident &&
                    wanted == static_cast<i64>(entry.UsedInflatedBytes))
                {
                    // Equality admits a full output epoch; a sub-byte speculative
                    // share must stay below resident usage after rounding.
                    if (entry.Diagnostics && wanted > 0) {
                        entry.Diagnostics->LimitDecision = EBufferLimitDecision::ResidentMinusOne;
                    }

                    wanted = std::max<i64>(wanted - 1, 0);
                }

                // A hard minimum on top of the pool: scaling and the pool room must
                // not starve a stream to zero, which can deadlock a computation
                // cycle.
                if (const i64 guarantee = (*entry.Spec)->JobGuarantee; wanted < guarantee) {
                    wanted = guarantee;
                    if (entry.Diagnostics) {
                        entry.Diagnostics->LimitDecision = EBufferLimitDecision::JobGuarantee;
                    }
                }
            }

            const i64 issuedPrev = issuance.IssuedLimit >= 0
                ? issuance.IssuedLimit
                : entry.StreamData->LimitUsageState->GetLimitBytes();
            // Shrinks always publish — the side bound (see
            // #TDynamicBufferStateManagerSpec::EnableV2) must not be deferred by the
            // anti-oscillation threshold; growth is hysteresed unless the limit is an
            // explicit override (overrides win outright) or the previous limit is
            // below the (reconfigured) job guarantee or, with backlog, below V2Floor.
            const bool bypassHysteresis = wanted > issuedPrev &&
                (entry.OverrideLimit.has_value() ||
                    issuedPrev < (*entry.Spec)->JobGuarantee ||
                    (entry.HasBacklog && issuedPrev < floor));
            const bool publish = issuance.IssuedLimit < 0 ||
                wanted < issuedPrev ||
                bypassHysteresis ||
                wanted - issuedPrev > publishThreshold * static_cast<double>(std::max<i64>(issuedPrev, 1));
            if (publish) {
                issuance.IssuedLimit = wanted;
                entry.StreamData->LimitUsageState->SetLimitBytes(wanted);
            } else if (entry.Diagnostics && issuance.IssuedLimit != wanted) {
                entry.Diagnostics->LimitDecision = EBufferLimitDecision::HysteresisKeptPrevious;
            }
            entry.StreamData->LimitBytesGauge.Update(issuance.IssuedLimit);
            if (entry.Diagnostics) {
                FillPlanDiagnostics(entry);
                entry.Diagnostics->FinalWantedLimit = wanted;
                entry.Diagnostics->Published = publish;
            }
        }
    }

    static void FillPlanDiagnostics(const TStreamPlan& entry)
    {
        auto& diagnostics = *entry.Diagnostics;
        diagnostics.EpochCycleSeconds = entry.EpochCycleSeconds;
        diagnostics.MaxDurationSeconds = entry.MaxDurationSeconds;
        diagnostics.AutomaticDurationApplied = entry.AutomaticDurationApplied;
        diagnostics.OverrideLimit = entry.OverrideLimit;
        diagnostics.HasBacklog = entry.HasBacklog;
        diagnostics.PeakInflightBytes = entry.PeakInflightBytes;
        diagnostics.UsedInflatedBytes = entry.UsedInflatedBytes;
        diagnostics.PendingInflatedBytes = entry.PendingInflatedBytes;
        diagnostics.WantedLimit = entry.WantedLimit;
        diagnostics.DemandBackedWantedLimit = entry.DemandBackedWantedLimit;
        diagnostics.SpeculativeResident = entry.SpeculativeResident;
        diagnostics.ResidentAwareSpeculativeWantedLimit = entry.ResidentAwareSpeculativeWantedLimit;
        if (entry.Issuance) {
            diagnostics.Headroom = entry.Issuance->Headroom;
            diagnostics.LastProbeDemand = entry.Issuance->LastProbeDemand;
            diagnostics.IssuedLimit = entry.Issuance->IssuedLimit;
        }
    }

private:
    const IJobDirectoryPtr JobDirectory_;
    const std::function<TInstant()> TimeProvider_;
    const std::vector<TWorkerGroupId> WorkerGroups_;

    YT_DECLARE_SPIN_LOCK(TSpinLock, Lock_);
    TDynamicBufferStateManagerSpecPtr DynamicSpec_;
    TStreamBufferDurationSnapshotPtr DurationSnapshot_;
    std::optional<TInstant> LastManageInstant_;
    const TPeriodicExecutorPtr BufferManagementExecutor_;
    TAtomicIntrusivePtr<TBufferDiagnostics> Diagnostics_;

    THashMap<TJobId, TJobState> JobIdToState_;
    TMessageTransferingInfoPtr MessageTransferingInfo_ = New<TMessageTransferingInfo>();
    NProfiling::TGauge InputCapacityGauge_ = WorkerProfiler().Gauge("/buffer_state/pools/input/capacity");
    NProfiling::TGauge OutputCapacityGauge_ = WorkerProfiler().Gauge("/buffer_state/pools/output/capacity");
};

////////////////////////////////////////////////////////////////////////////////

void TBufferStreamDiagnostics::Register(TRegistrar registrar)
{
    registrar.Parameter("measured_demand", &TThis::MeasuredDemand)
        .Default();
    registrar.Parameter("baseline_demand", &TThis::BaselineDemand)
        .Default();
    registrar.Parameter("io_ratio", &TThis::IORatio)
        .Default();
    registrar.Parameter("fast_path_demand", &TThis::FastPathDemand)
        .Default();
    registrar.Parameter("offered_rate", &TThis::OfferedRate)
        .Default();
    registrar.Parameter("max_drain_rate", &TThis::MaxDrainRate)
        .Default();
    registrar.Parameter("max_drain_rate_filled_bucket_count", &TThis::MaxDrainRateFilledBucketCount)
        .Default();
    registrar.Parameter("seed_demand", &TThis::SeedDemand)
        .Default();
    registrar.Parameter("demand", &TThis::Demand)
        .Default();
    registrar.Parameter("smoothed_demand", &TThis::SmoothedDemand)
        .Default();
    registrar.Parameter("epoch_cycle_seconds", &TThis::EpochCycleSeconds)
        .Default();
    registrar.Parameter("max_duration_seconds", &TThis::MaxDurationSeconds)
        .Default();
    registrar.Parameter("automatic_duration_applied", &TThis::AutomaticDurationApplied)
        .Default();
    registrar.Parameter("override_limit", &TThis::OverrideLimit)
        .Default();
    registrar.Parameter("has_backlog", &TThis::HasBacklog)
        .Default();
    registrar.Parameter("active_bytes", &TThis::ActiveBytes)
        .Default();
    registrar.Parameter("peak_inflight_bytes", &TThis::PeakInflightBytes)
        .Default();
    registrar.Parameter("used_inflated_bytes", &TThis::UsedInflatedBytes)
        .Default();
    registrar.Parameter("pending_inflated_bytes", &TThis::PendingInflatedBytes)
        .Default();
    registrar.Parameter("utilization", &TThis::Utilization)
        .Default();
    registrar.Parameter("headroom", &TThis::Headroom)
        .Default();
    registrar.Parameter("last_probe_demand", &TThis::LastProbeDemand)
        .Default();
    registrar.Parameter("demand_floor", &TThis::DemandFloor)
        .Default();
    registrar.Parameter("demand_drain_cap", &TThis::DemandDrainCap)
        .Default();
    registrar.Parameter("fair_share_probe", &TThis::FairShareProbe)
        .Default();
    registrar.Parameter("drain_cap", &TThis::DrainCap)
        .Default();
    registrar.Parameter("stream_floor", &TThis::StreamFloor)
        .Default();
    registrar.Parameter("wanted_limit", &TThis::WantedLimit)
        .Default();
    registrar.Parameter("demand_backed_wanted_limit", &TThis::DemandBackedWantedLimit)
        .Default();
    registrar.Parameter("speculative_resident", &TThis::SpeculativeResident)
        .Default();
    registrar.Parameter("resident_aware_speculative_wanted_limit", &TThis::ResidentAwareSpeculativeWantedLimit)
        .Default();
    registrar.Parameter("demand_backed_scale", &TThis::DemandBackedScale)
        .Default(1.0);
    registrar.Parameter("speculative_scale", &TThis::SpeculativeScale)
        .Default(1.0);
    registrar.Parameter("pool_room", &TThis::PoolRoom)
        .Default();
    registrar.Parameter("final_wanted_limit", &TThis::FinalWantedLimit)
        .Default();
    registrar.Parameter("published", &TThis::Published)
        .Default();
    registrar.Parameter("issued_limit", &TThis::IssuedLimit)
        .Default();
    registrar.Parameter("limit_decision", &TThis::LimitDecision)
        .Default();
    registrar.Parameter("input_buffer", &TThis::InputBuffer)
        .Default();
}

void TBufferPoolDiagnostics::Register(TRegistrar registrar)
{
    registrar.Parameter("effective_pool", &TThis::EffectivePool)
        .Default();
    registrar.Parameter("total_demand", &TThis::TotalDemand)
        .Default();
    registrar.Parameter("demand_backed_total", &TThis::DemandBackedTotal)
        .Default();
    registrar.Parameter("used_total", &TThis::UsedTotal)
        .Default();
    registrar.Parameter("demand_backed_scale", &TThis::DemandBackedScale)
        .Default(1.0);
    registrar.Parameter("speculative_resident", &TThis::SpeculativeResident)
        .Default();
    registrar.Parameter("speculative_growth_wanted", &TThis::SpeculativeGrowthWanted)
        .Default();
    registrar.Parameter("speculative_room", &TThis::SpeculativeRoom)
        .Default();
    registrar.Parameter("speculative_growth_scale", &TThis::SpeculativeGrowthScale)
        .Default(1.0);
    registrar.Parameter("remaining_pool", &TThis::RemainingPool)
        .Default();
    registrar.Parameter("speculative_wanted_total", &TThis::SpeculativeWantedTotal)
        .Default();
    registrar.Parameter("speculative_scale", &TThis::SpeculativeScale)
        .Default(1.0);
}

void TJobBufferDiagnostics::Register(TRegistrar registrar)
{
    registrar.Parameter("computation_id", &TThis::ComputationId)
        .Default();
    registrar.Parameter("median_epoch_cycle_seconds", &TThis::MedianEpochCycleSeconds)
        .Default();
    registrar.Parameter("smoothed_epoch_cycle_seconds", &TThis::SmoothedEpochCycleSeconds)
        .Default();
    registrar.Parameter("input_demand", &TThis::InputDemand)
        .Default();
    registrar.Parameter("input_inflated_rate", &TThis::InputInflatedRate)
        .Default();
    registrar.Parameter("input_streams", &TThis::InputStreams)
        .Default();
    registrar.Parameter("output_streams", &TThis::OutputStreams)
        .Default();
}

void TBufferDiagnostics::Register(TRegistrar registrar)
{
    registrar.Parameter("manage_instant", &TThis::ManageInstant)
        .Default();
    registrar.Parameter("enable_v2", &TThis::EnableV2)
        .Default();
    registrar.Parameter("input_pool", &TThis::InputPool)
        .Default();
    registrar.Parameter("output_pool", &TThis::OutputPool)
        .Default();
    registrar.Parameter("jobs", &TThis::Jobs)
        .Default();
}

////////////////////////////////////////////////////////////////////////////////

class TPartitionBufferState
    : public IPartitionBufferState
{
public:
    TPartitionBufferState(
        IBufferStateManagerPtr manager,
        TJobId jobId,
        TStreamLimitUsageStateMap outputStreamLimitUsageStates)
        : Manager_(std::move(manager))
        , JobId_(jobId)
        , OutputStreamLimitUsageStates_(std::move(outputStreamLimitUsageStates))
    { }

    void SeedWarmup(const TPartitionBufferWarmup& warmup) override
    {
        Manager_->SeedJob(JobId_, warmup);
    }

    TPartitionBufferWarmup GetWarmup() override
    {
        return Manager_->GetJobWarmup(JobId_);
    }

    bool IsWarmupEnabled() override
    {
        return Manager_->IsV2Enabled();
    }

    TDuration GetWarmupRefreshPeriod() override
    {
        return Manager_->GetWarmupRefreshPeriod();
    }

    const TStreamLimitUsageStateMap& GetOutputStreamLimitUsageStates() const override
    {
        return OutputStreamLimitUsageStates_;
    }

private:
    const IBufferStateManagerPtr Manager_;
    const TJobId JobId_;
    const TStreamLimitUsageStateMap OutputStreamLimitUsageStates_;
};

IPartitionBufferStatePtr CreatePartitionBufferState(
    IBufferStateManagerPtr manager,
    TJobId jobId,
    TStreamLimitUsageStateMap outputStreamLimitUsageStates)
{
    return New<TPartitionBufferState>(std::move(manager), jobId, std::move(outputStreamLimitUsageStates));
}

IBufferStateManagerPtr CreateBufferStateManager(
    IInvokerPtr invoker,
    IJobDirectoryPtr jobDirectory,
    TDynamicBufferStateManagerSpecPtr dynamicSpec,
    std::function<TInstant()> timeProvider,
    std::vector<TWorkerGroupId> workerGroups,
    bool enablePeriodicManagement)
{
    auto manager = New<TBufferStateManager>(
        std::move(invoker),
        std::move(jobDirectory),
        std::move(dynamicSpec),
        std::move(timeProvider),
        std::move(workerGroups));
    if (enablePeriodicManagement) {
        manager->Initialize();
    }
    return manager;
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow::NWorker
