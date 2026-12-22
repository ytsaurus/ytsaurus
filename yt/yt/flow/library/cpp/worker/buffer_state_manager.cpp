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

//! See buffer_state_manager.md for the V2 allocation rationale and regression cases.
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

    struct TGrant
    {
        i64 Limit = 0;
        bool IssuedUncut = false;

        bool operator==(const TGrant&) const = default;
    };

    //! V2 issuance state of one stream-side limit entity.
    struct TIssuanceState
    {
        //! Windowed-max drain rate; the bucket adapts to the job's epoch cycle.
        TMaxRateEstimator MaxDrainRate;
        //! Headroom above the used peak; what probes beyond measured demand.
        i64 Headroom = 0;
        i64 IssuedLimit = -1;
        i64 PreviousObservedUsedInflatedBytes = 0;
        bool PoolCut = false;
        //! Previous grant retained for one interval when a usage update overlaps a grant transition.
        std::optional<TGrant> OverlappingGrant;
        //! Demand seen at the last headroom growth. Input probing requires demand
        //! growth; output probing may also grow when the previous grant becomes resident.
        double LastProbeDemand = 0;
        //! Keeps the warm-start sizing until the selected estimator can replace it.
        double SeedDemand = 0;
        //! Slow EMA of the planned demand, fed to the persisted warmup: the
        //! instantaneous demand is spiky, and every >25% wiggle would turn an
        //! otherwise-empty epoch transaction into a state write.
        double SmoothedDemand = 0;

        TGrant GetPreviousGrant(const TStreamLimitUsageStatePtr& state) const
        {
            return {
                .Limit = IssuedLimit >= 0 ? IssuedLimit : state->GetLimitBytes(),
                .IssuedUncut = IssuedLimit >= 0 && !PoolCut,
            };
        }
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
        ui64 UpdateVersion = 0;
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
        bool Constrained = false;
        bool ReachedLimit = false;
        double BacklogHint = 0;
        double DrainSupport = 0;
        i64 WantedLimit = 0;
        EBufferLimitDecision WantedLimitReason = EBufferLimitDecision::UsedPlusHeadroom;
        i64 DemandBackedWantedLimit = 0;
        std::array<i64, 3> Claims{};
        std::array<i64, 3> Targets{};
        std::array<i64, 3> Growth{};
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

            if (!isInput) {
                // Idle windows collected before warmup must not retire the restored output demand.
                issuance.MaxDrainRate = {};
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
            ui64 UpdateVersion = 0;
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
            double BacklogHint = 0;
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
                auto observation = DynamicSpec_->EnableV2
                    ? streamData.LimitUsageState->ReadAndResetUsageObservation()
                    : TStreamUsageObservation{streamData.LimitUsageState->Read(), streamData.LimitUsageState->ReadAndResetMaxInflatedInflightBytes()};
                const auto& usage = observation.Usage;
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
                i64 maxInflightBytes = observation.MaxInflatedInflightBytes;
                i64 currentLimit = streamData.LimitUsageState->GetLimitBytes();
                streamData.UtilizationGauge.Update(
                    currentLimit > 0 ? static_cast<double>(maxInflightBytes) / static_cast<double>(currentLimit) : 0.0);
                measurements[streamId] = TStreamMeasurements{
                    .StreamData = &streamData,
                    .UpdateVersion = observation.UpdateVersion,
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
            double chainSeconds = estimate
                ? std::min(estimate->ChainSeconds, maxDurationSeconds)
                : epochCycleSeconds;
            double drainBucketSeconds = isInput ? epochCycleSeconds : std::max(epochCycleSeconds, chainSeconds);
            double demand = streamMeasurements.V1Demand;
            double stableDemand = demand;
            bool reachedLimit = false;
            bool constrained = false;
            std::optional<double> maxDrainRate;
            std::optional<double> meanDrainRate;
            std::optional<double> ownGrantPeakDrainRate;
            if (issuance) {
                const auto previousGrant = issuance->GetPreviousGrant(streamMeasurements.StreamData->LimitUsageState);
                // The preceding accepted resident snapshot starts this interval,
                // even if its peak was consumed before a drain-only update.
                double activeBytes = std::max({
                    static_cast<double>(issuance->PreviousObservedUsedInflatedBytes),
                    streamMeasurements.PeakInflightBytes,
                    streamMeasurements.UsedInflatedBytes,
                });
                issuance->PreviousObservedUsedInflatedBytes = static_cast<i64>(streamMeasurements.UsedInflatedBytes);
                reachedLimit = activeBytes > 0 && activeBytes >= previousGrant.Limit;
                i64 streamFloor = std::min<i64>(DynamicSpec_->V2Floor, std::max<i64>(spec->JobLimit, spec->JobGuarantee));
                bool clean = !reachedLimit;
                bool ownGrant = previousGrant.IssuedUncut && previousGrant.Limit >= streamFloor;
                bool ownLimitReached = reachedLimit && ownGrant;
                if (const auto& other = issuance->OverlappingGrant) {
                    // A peak may belong to either grant. Only ending residency is
                    // known to have been observed under the current grant.
                    bool reachedOther = activeBytes > 0 && activeBytes >= other->Limit;
                    clean &= !reachedOther;
                    ownGrant &= other->IssuedUncut && other->Limit >= streamFloor;
                    bool endsAtLimit = streamMeasurements.UsedInflatedBytes > 0 && streamMeasurements.UsedInflatedBytes >= previousGrant.Limit;
                    ownLimitReached = ownGrant && ((reachedLimit && reachedOther) || endsAtLimit);
                }
                issuance->MaxDrainRate.SetBucketCount(DynamicSpec_->MaxRateEstimatorBuckets);
                issuance->MaxDrainRate.Update(
                    streamMeasurements.InflatedDrainedTotal,
                    now,
                    TDuration::Seconds(drainBucketSeconds),
                    clean,
                    ownLimitReached,
                    TDuration::Seconds(epochCycleSeconds),
                    ownGrant);
                maxDrainRate = issuance->MaxDrainRate.GetMaxRate();
                meanDrainRate = issuance->MaxDrainRate.GetMeanRate();
                // A pool cut prevents new own-grant evidence, but does not erase its finite history.
                constrained = issuance->MaxDrainRate.HasRecentOwnLimitReached();
                if (constrained) {
                    ownGrantPeakDrainRate = issuance->MaxDrainRate.GetMaxOwnGrantRate(/*includeObservations*/ !isInput);
                }
                const auto& stableDrainRate = constrained ? ownGrantPeakDrainRate : meanDrainRate;
                // An idle clean window can retire the seed. A zero fine observation
                // while waiting for the first acknowledgement cannot.
                const auto& sizingRate = isInput ? maxDrainRate : stableDrainRate;
                if (sizingRate && (*sizingRate > 0 || (!isInput && !constrained))) {
                    issuance->SeedDemand = 0;
                }
                auto withIndependentDemand = [&] (double rate) {
                    return std::max({
                        rate,
                        streamMeasurements.Baseline,
                        DynamicSpec_->V2UseOfferedRate ? streamMeasurements.OfferedRate : 0.0,
                        issuance->SeedDemand,
                    });
                };
                stableDemand = withIndependentDemand(stableDrainRate.value_or(0.0));
                demand = isInput ? withIndependentDemand(maxDrainRate.value_or(0.0)) : stableDemand;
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
                    streamDiagnostics->MeanDrainRate = meanDrainRate;
                    streamDiagnostics->ObservedPeakDrainRate = issuance->MaxDrainRate.GetMaxObservedRate();
                    streamDiagnostics->OwnGrantPeakDrainRate = ownGrantPeakDrainRate;
                    streamDiagnostics->DrainBucketSeconds = drainBucketSeconds;
                    streamDiagnostics->StableDemand = stableDemand;
                    streamDiagnostics->Constrained = constrained;
                    streamDiagnostics->MaxDrainRateFilledBucketCount = issuance->MaxDrainRate.GetFilledBucketCount();
                    streamDiagnostics->SeedDemand = issuance->SeedDemand;
                    streamDiagnostics->SmoothedDemand = issuance->SmoothedDemand;
                }
            }

            plans.push_back({
                .StreamData = streamMeasurements.StreamData,
                .Issuance = issuance,
                .UpdateVersion = streamMeasurements.UpdateVersion,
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
                .Constrained = constrained,
                .ReachedLimit = reachedLimit,
                .BacklogHint = isInput
                    ? std::max(streamMeasurements.PeakInflightBytes, streamMeasurements.UsedInflatedBytes) + streamMeasurements.PendingInflatedBytes
                    : streamMeasurements.BacklogHint,
                .DrainSupport = issuance
                    ? std::max(issuance->MaxDrainRate.GetMaxDelta(), meanDrainRate.value_or(0.0) * chainSeconds)
                    : 0,
                .Diagnostics = streamDiagnostics,
            });
            return stableDemand;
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
            double jobInputBacklog = 0;
            for (auto& [streamId, streamMeasurements] : inputMeasurements) {
                auto* issuance = DynamicSpec_->EnableV2 ? &jobState.InputIssuance[streamId] : nullptr;
                auto* streamDiagnostics = jobDiagnostics ? &jobDiagnostics->InputStreams[streamId] : nullptr;
                jobInputDemand += planStream(streamId, jobState.ComputationId, streamMeasurements, issuance, DynamicSpec_->InputBuffer, /*isInput*/ true, epochCycleSeconds, &totalInputDemand, streamDiagnostics);
                jobInputBacklog += streamMeasurements.UsedInflatedBytes + streamMeasurements.PendingInflatedBytes;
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
                    // Propagate stable input demand so one short peak is not multiplied
                    // into an independent demand claim on every output.
                    double producedInflatedRate = streamMeasurements.StreamData->ProducedInflatedBytesRate->GetLastRate().value_or(0.0);
                    // The cap only guards against a degenerate ratio when the input
                    // rate measurement is vanishingly small.
                    double ratio = totalInputInflatedRate > 0
                        ? std::min(producedInflatedRate / totalInputInflatedRate, MaxSaneIORatio)
                        : 0.0;
                    streamMeasurements.Baseline = std::max(streamMeasurements.Baseline, ratio * jobInputDemand);
                    streamMeasurements.BacklogHint = ratio * jobInputBacklog;
                    if (streamDiagnostics) {
                        streamDiagnostics->IORatio = ratio;
                        streamDiagnostics->FastPathDemand = ratio * jobInputDemand;
                    }
                }
                // The producer cycle still sets the BDP floor; acknowledgements use
                // their separate structural bucket in planStream.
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
        const double growth = DynamicSpec_->V2HeadroomGrowthFactor;
        const double highUtilization = DynamicSpec_->V2HighUtilizationThreshold;
        const std::array<double, 2> pools = {
            static_cast<double>(EffectiveFairSharePool(DynamicSpec_->InputBuffer)),
            static_cast<double>(EffectiveFairSharePool(DynamicSpec_->OutputBuffer)),
        };
        auto isProbingOutput = [] (const TStreamPlan& entry) {
            return !entry.IsInput && !entry.AutomaticDurationApplied &&
                !entry.OverrideLimit && std::max(entry.PeakInflightBytes, entry.UsedInflatedBytes) > 0;
        };
        int outputProbeCount = 0;
        for (const auto& entry : plans) {
            outputProbeCount += isProbingOutput(entry);
        }

        std::array<std::array<double, 3>, 2> totals{};
        std::array<double, 2> used{};
        for (auto& entry : plans) {
            auto& issuance = *entry.Issuance;
            const i64 jobLimit = std::max<i64>((*entry.Spec)->JobGuarantee, (*entry.Spec)->JobLimit);
            const i64 discoveryCap = std::min(floor, jobLimit);
            const i64 minimumHeadroom = std::min<i64>(64_KB, discoveryCap);
            const i64 issuedPrev = issuance.GetPreviousGrant(entry.StreamData->LimitUsageState).Limit;
            const double active = std::max(entry.PeakInflightBytes, entry.UsedInflatedBytes);
            const double utilization = active / std::max<double>(issuedPrev, 1);
            if (utilization > highUtilization) {
                if (entry.PendingInflatedBytes > issuance.Headroom ||
                    (!entry.IsInput && active > issuance.Headroom) ||
                    entry.Demand > issuance.LastProbeDemand * 1.25 ||
                    issuance.LastProbeDemand == 0)
                {
                    issuance.Headroom = static_cast<i64>(std::min<double>(
                        jobLimit,
                        std::max(issuance.Headroom, minimumHeadroom) * growth));
                    issuance.LastProbeDemand = std::max(entry.Demand, 1.0);
                }
            } else if (utilization < highUtilization / 2) {
                issuance.Headroom = static_cast<i64>(issuance.Headroom / growth);
                issuance.LastProbeDemand = std::min(issuance.LastProbeDemand, entry.Demand);
            }
            issuance.Headroom = std::clamp(issuance.Headroom, minimumHeadroom, jobLimit);

            const int side = entry.IsInput ? 0 : 1;
            const i64 bdp = static_cast<i64>(std::min<double>(
                jobLimit,
                DynamicSpec_->V2GainEpochs * entry.Demand * entry.EpochCycleSeconds));
            const i64 demandCap = static_cast<i64>(std::min<double>(
                jobLimit,
                std::max(entry.Demand * entry.MaxDurationSeconds, entry.PendingInflatedBytes)));
            const double probe = isProbingOutput(entry) && outputProbeCount > 0
                ? pools[side] / (2 * outputProbeCount)
                : 0;
            const i64 drainCap = static_cast<i64>(std::min<double>(jobLimit, std::max<double>(demandCap, probe)));
            const i64 streamFloor = entry.HasBacklog
                ? static_cast<i64>(std::min<double>(discoveryCap, std::max({active + issuance.Headroom, entry.BacklogHint, entry.DrainSupport})))
                : 0;
            if (entry.OverrideLimit) {
                entry.WantedLimit = static_cast<i64>(*entry.OverrideLimit);
            } else if (entry.HasBacklog) {
                double wanted = active + issuance.Headroom;
                if (bdp > wanted) {
                    wanted = bdp;
                    entry.WantedLimitReason = EBufferLimitDecision::DemandFloor;
                }
                const i64 upper = std::min(jobLimit, std::max(drainCap, streamFloor));
                if (wanted < streamFloor) {
                    wanted = streamFloor;
                    entry.WantedLimitReason = EBufferLimitDecision::StreamFloor;
                } else if (wanted > upper) {
                    wanted = upper;
                    entry.WantedLimitReason = streamFloor > drainCap
                        ? EBufferLimitDecision::StreamFloor
                        : EBufferLimitDecision::DrainCap;
                }
                entry.WantedLimit = static_cast<i64>(wanted);
            }
            if (!entry.OverrideLimit) {
                const i64 nonSpeculative = std::min(entry.WantedLimit, std::max(demandCap, streamFloor));
                i64 backed = nonSpeculative;
                if (!entry.IsInput) {
                    const i64 grown = issuance.Headroom > discoveryCap ? issuance.Headroom : 0;
                    // A drain that reached a pool-cut limit only supports discovery, even after an earlier own-limit hit.
                    const double stableCap = entry.Constrained
                        ? demandCap
                        : std::min<double>(demandCap, std::max<double>(bdp, active + grown));
                    backed = static_cast<i64>(std::min<double>(entry.WantedLimit, std::max(stableCap, std::min<double>(streamFloor, active))));
                }
                entry.DemandBackedWantedLimit = backed;
                entry.Claims = {
                    backed,
                    nonSpeculative - backed,
                    entry.WantedLimit - nonSpeculative,
                };
                used[side] += entry.UsedInflatedBytes;
                for (int tier = 0; tier < 3; ++tier) {
                    totals[side][tier] += entry.Claims[tier];
                }
            }
            entry.StreamData->LimitUsageState->SetDemandBytes(entry.OverrideLimit
                    ? std::nullopt
                    : std::optional<i64>(entry.DemandBackedWantedLimit));
            entry.StreamData->DemandGauge.Update(entry.DemandBackedWantedLimit);
            if (entry.Diagnostics) {
                entry.Diagnostics->ActiveBytes = active;
                entry.Diagnostics->Utilization = utilization;
                entry.Diagnostics->DemandFloor = bdp;
                entry.Diagnostics->DemandDrainCap = demandCap;
                entry.Diagnostics->FairShareProbe = probe;
                entry.Diagnostics->DrainCap = drainCap;
                entry.Diagnostics->StreamFloor = streamFloor;
            }
        }
        UpdatePoolCapacityGauges();

        std::array<std::array<double, 3>, 2> targetScales{};
        std::array<std::array<double, 3>, 2> growthScales{};
        std::array<double, 2> growthRoom{};
        std::array<double, 2> growthAllocated{};
        for (int side = 0; side < 2; ++side) {
            double remaining = pools[side];
            for (int tier = 0; tier < 3; ++tier) {
                double room = tier == 2 ? std::min(remaining, pools[side] / 2) : remaining;
                double scale = totals[side][tier] > room ? room / totals[side][tier] : 1;
                targetScales[side][tier] = scale;
                for (auto& entry : plans) {
                    if (entry.OverrideLimit || (entry.IsInput ? 0 : 1) != side) {
                        continue;
                    }
                    entry.Targets[tier] = static_cast<i64>(entry.Claims[tier] * scale);
                    remaining -= entry.Targets[tier];
                }
                remaining = std::max(remaining, 0.0);
            }

            // Targets may fall below occupied bytes; only acknowledged releases create growth room.
            growthRoom[side] = std::max(pools[side] - used[side], 0.0);
            remaining = growthRoom[side];
            for (int tier = 0; tier < 3; ++tier) {
                double total = 0;
                for (auto& entry : plans) {
                    if (entry.OverrideLimit || (entry.IsInput ? 0 : 1) != side) {
                        continue;
                    }
                    i64 prefix = 0;
                    for (int previous = 0; previous <= tier; ++previous) {
                        prefix += entry.Targets[previous];
                    }
                    double previousGrowth = std::max(prefix - entry.Targets[tier] - entry.UsedInflatedBytes, 0.0);
                    entry.Growth[tier] = static_cast<i64>(std::max(prefix - entry.UsedInflatedBytes, 0.0) - previousGrowth);
                    total += entry.Growth[tier];
                }
                double scale = total > remaining ? remaining / total : 1;
                growthScales[side][tier] = scale;
                for (auto& entry : plans) {
                    if (entry.OverrideLimit || (entry.IsInput ? 0 : 1) != side) {
                        continue;
                    }
                    entry.Growth[tier] = static_cast<i64>(entry.Growth[tier] * scale);
                    remaining -= entry.Growth[tier];
                }
                remaining = std::max(remaining, 0.0);
            }
            growthAllocated[side] = growthRoom[side] - remaining;
        }

        if (diagnostics) {
            for (int side = 0; side < 2; ++side) {
                auto& pool = side == 0 ? diagnostics->InputPool : diagnostics->OutputPool;
                pool.DemandBackedTotal = totals[side][0];
                pool.FloorWantedTotal = totals[side][1];
                pool.SpeculativeWantedTotal = totals[side][2];
                pool.UsedTotal = used[side];
                pool.DemandBackedScale = targetScales[side][0];
                pool.FloorScale = targetScales[side][1];
                pool.SpeculativeScale = targetScales[side][2];
                pool.GrowthRoom = growthRoom[side];
                pool.AllocatedGrowth = growthAllocated[side];
                pool.DemandGrowthScale = growthScales[side][0];
                pool.FloorGrowthScale = growthScales[side][1];
                pool.SpeculativeGrowthScale = growthScales[side][2];
            }
        }

        for (auto& entry : plans) {
            auto& issuance = *entry.Issuance;
            const int side = entry.IsInput ? 0 : 1;
            i64 wanted = entry.WantedLimit;
            i64 target = entry.Targets[0] + entry.Targets[1] + entry.Targets[2];
            i64 increment = entry.Growth[0] + entry.Growth[1] + entry.Growth[2];
            const auto& state = entry.StreamData->LimitUsageState;
            const auto previousGrant = issuance.GetPreviousGrant(state);
            issuance.PoolCut = false;
            auto decision = entry.OverrideLimit ? EBufferLimitDecision::Override
                : !entry.HasBacklog             ? EBufferLimitDecision::NoBacklog
                                                : entry.WantedLimitReason;
            if (!entry.OverrideLimit) {
                wanted = std::min(target, static_cast<i64>(entry.UsedInflatedBytes) + increment);
                issuance.PoolCut = wanted < entry.WantedLimit;
                if (wanted < target) {
                    decision = EBufferLimitDecision::PoolRoom;
                } else if (target < entry.WantedLimit) {
                    decision = entry.Targets[0] < entry.Claims[0] ? EBufferLimitDecision::DemandBackedScale
                        : entry.Targets[1] < entry.Claims[1]      ? EBufferLimitDecision::FloorScale
                                                                  : EBufferLimitDecision::SpeculativeScale;
                }
                if (entry.WantedLimit > entry.UsedInflatedBytes && increment == 0 &&
                    wanted > 0 && wanted == entry.UsedInflatedBytes)
                {
                    --wanted;
                    decision = EBufferLimitDecision::ResidentMinusOne;
                }
                if (const i64 guarantee = (*entry.Spec)->JobGuarantee; wanted < guarantee) {
                    wanted = guarantee;
                    decision = EBufferLimitDecision::JobGuarantee;
                }
            }

            const i64 issuedPrev = previousGrant.Limit;
            const bool bypassHysteresis = wanted > issuedPrev &&
                (entry.OverrideLimit || issuedPrev < (*entry.Spec)->JobGuarantee ||
                    (entry.HasBacklog && issuedPrev < floor) || entry.ReachedLimit);
            const bool publish = issuance.IssuedLimit < 0 || wanted < issuedPrev || bypassHysteresis ||
                wanted - issuedPrev > DynamicSpec_->V2PublishThreshold * std::max<i64>(issuedPrev, 1);
            if (publish) {
                issuance.IssuedLimit = wanted;
                state->SetLimitBytes(wanted);
            } else if (issuance.IssuedLimit != wanted) {
                decision = EBufferLimitDecision::HysteresisKeptPrevious;
            }
            issuance.OverlappingGrant.reset();
            const TGrant currentGrant{issuance.IssuedLimit, !issuance.PoolCut};
            if (previousGrant != currentGrant && !state->IsUsageObservationCurrent(entry.UpdateVersion)) {
                issuance.OverlappingGrant = previousGrant;
            }
            entry.StreamData->LimitBytesGauge.Update(issuance.IssuedLimit);
            if (entry.Diagnostics) {
                FillPlanDiagnostics(entry);
                entry.Diagnostics->FloorWantedLimit = entry.Claims[1];
                entry.Diagnostics->DemandBackedScale = targetScales[side][0];
                entry.Diagnostics->FloorScale = targetScales[side][1];
                entry.Diagnostics->SpeculativeScale = targetScales[side][2];
                entry.Diagnostics->FairTarget = target;
                entry.Diagnostics->AllocatedGrowth = increment;
                entry.Diagnostics->PoolCut = issuance.PoolCut;
                entry.Diagnostics->FinalWantedLimit = wanted;
                entry.Diagnostics->Published = publish;
                entry.Diagnostics->LimitDecision = decision;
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
    registrar.Parameter("floor_wanted_limit", &TThis::FloorWantedLimit)
        .Default();
    registrar.Parameter("floor_scale", &TThis::FloorScale)
        .Default();
    registrar.Parameter("fair_target", &TThis::FairTarget)
        .Default();
    registrar.Parameter("allocated_growth", &TThis::AllocatedGrowth)
        .Default();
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
    registrar.Parameter("mean_drain_rate", &TThis::MeanDrainRate)
        .Default();
    registrar.Parameter("observed_peak_drain_rate", &TThis::ObservedPeakDrainRate)
        .Default();
    registrar.Parameter("own_grant_peak_drain_rate", &TThis::OwnGrantPeakDrainRate)
        .Default();
    registrar.Parameter("drain_bucket_seconds", &TThis::DrainBucketSeconds)
        .Default();
    registrar.Parameter("stable_demand", &TThis::StableDemand)
        .Default();
    registrar.Parameter("constrained", &TThis::Constrained)
        .Default();
    registrar.Parameter("pool_cut", &TThis::PoolCut)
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
    registrar.Parameter("demand_backed_scale", &TThis::DemandBackedScale)
        .Default(1.0);
    registrar.Parameter("speculative_scale", &TThis::SpeculativeScale)
        .Default(1.0);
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
    registrar.Parameter("floor_wanted_total", &TThis::FloorWantedTotal)
        .Default();
    registrar.Parameter("floor_scale", &TThis::FloorScale)
        .Default();
    registrar.Parameter("growth_room", &TThis::GrowthRoom)
        .Default();
    registrar.Parameter("allocated_growth", &TThis::AllocatedGrowth)
        .Default();
    registrar.Parameter("demand_growth_scale", &TThis::DemandGrowthScale)
        .Default();
    registrar.Parameter("floor_growth_scale", &TThis::FloorGrowthScale)
        .Default();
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
    registrar.Parameter("speculative_growth_scale", &TThis::SpeculativeGrowthScale)
        .Default(1.0);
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
