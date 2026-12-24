#include "computation_tracer.h"

#include <yt/yt/flow/library/cpp/common/computation.h>
#include <yt/yt/flow/library/cpp/common/flow_view.h>
#include <yt/yt/flow/library/cpp/common/spec.h>

#include <yt/yt/library/profiling/producer.h>

#include <yt/yt/core/misc/collection_helpers.h>
#include <yt/yt/core/tracing/trace_context.h>

#include <library/cpp/yt/system/spin_lock.h>

#include <util/generic/adaptor.h>
#include <util/random/random.h>

namespace NYT::NFlow {

using namespace NProfiling;
using namespace NTracing;

////////////////////////////////////////////////////////////////////////////////

class TComputationTracer
    : public IComputationTracer
{
public:
    TComputationTracer(TComputationContextPtr context, TComputationSpecPtr spec, TDynamicPartitionTracerSpecPtr dynamicSpec)
        : Context_(std::move(context))
        , Spec_(std::move(spec))
        , SensorProducer_(New<TSensorProducer>(MakeWeak(this)))
    {
        DoReconfigure(dynamicSpec);
        SubscribeReconfigured(BIND(&TComputationTracer::DoReconfigure, MakeWeak(this)));
        Context_->Profiler.WithMemOnly().AddProducer(/*prefix*/ "", SensorProducer_);
    }

    TTraceContextPtr CreateInitTraceContext() override
    {
        auto context = CreateTraceContextFromCurrentWithNewTraceId("YTFlow.Worker.Computation.Init");
        context->SetRecorded(); // For adequate finish time.
        AddComputationProfilingTags(context);
        if (RandomNumber<double>() < TraceProbability_.load(std::memory_order::relaxed)) {
            PrepareSampledTraceContext(context);
        }
        RegisterPart("Init", context, EEpochPartKind::Processing);
        return context;
    }

    TTraceContextPtr StartEpochTraceContext(i64 epochId) override
    {
        if (RootTraceContext_ && EpochInRoot_ >= EpochsInTraceContext_.load(std::memory_order::relaxed)) {
            RootTraceContext_->Finish();
            RootTraceContext_ = {};
            EpochInRoot_ = 0;
        }
        if (!RootTraceContext_) {
            RootTraceContext_ = CreateTraceContextFromCurrentWithNewTraceId("YTFlow.Worker.Computation.EpochsRoot");
            RootTraceContext_->SetRecorded(); // For adequate finish time.
            AddComputationProfilingTags(RootTraceContext_);
            if (RandomNumber<double>() < TraceProbability_.load(std::memory_order::relaxed)) {
                PrepareSampledTraceContext(RootTraceContext_);
            }
        }

        EpochTraceContext_ = RootTraceContext_->CreateChild("YTFlow.Worker.Computation.Epoch");
        EpochTraceContext_->AddTag("ytflow.epoch_id", epochId);
        EpochTraceContext_->AddLoggingTag("EpochId", epochId);
        YT_VERIFY(!EpochTraceContext_->IsFinished());
        ++EpochInRoot_;
        RegisterPart("Unknown", EpochTraceContext_, EEpochPartKind::Processing);
        return EpochTraceContext_;
    }

    TTraceContextPtr CreateEpochPartTraceContext(TStringBuf partName, std::optional<EEpochPartKind> kind) override
    {
        const std::string name{partName};
        YT_VERIFY(EpochTraceContext_);
        YT_VERIFY(!EpochTraceContext_->IsFinished());
        auto parentTraceContext = EpochTraceContext_;
        auto parentKind = EEpochPartKind::Processing;

        // If current trace context is from our hierarchy, then take it instead of epoch root.
        if (const auto* currentTraceContext = TryGetCurrentTraceContext();
            currentTraceContext && currentTraceContext != parentTraceContext.Get())
        {
            auto guard = Guard(Lock_);
            for (const auto& part : Reversed(Parts_)) {
                if (part.TraceContext.Get() == currentTraceContext) {
                    parentTraceContext = part.TraceContext;
                    parentKind = part.Kind;
                    break;
                }
            }
        }

        auto partTraceContext = parentTraceContext->CreateChild(Format("%v.%v", parentTraceContext->GetSpanName(), name));
        RegisterPart(name, partTraceContext, kind.value_or(parentKind));
        return partTraceContext;
    }

    THashMap<EEpochPartKind, TPartState> GetPartStatesByKind() override
    {
        auto guard = Guard(Lock_);
        Flush(guard);
        const TInstant now = GetInstant();
        const auto halfDecayPeriod = TDuration::Seconds(WallTimeHalfDecayPeriodSeconds_.load(std::memory_order::relaxed));
        for (auto& [kind, part] : PartStatesByKind_) {
            DecayWallTime(part, now, halfDecayPeriod);
        }

        return PartStatesByKind_;
    }

    THashMap<std::string, TPartState> GetPartStates() override
    {
        auto guard = Guard(Lock_);
        Flush(guard);

        const TInstant now = GetInstant();
        const auto halfDecayPeriod = TDuration::Seconds(WallTimeHalfDecayPeriodSeconds_.load(std::memory_order::relaxed));
        for (auto& [partName, part] : PartStates_) {
            DecayWallTime(part, now, halfDecayPeriod);
        }

        return PartStates_;
    }

private:
    class TSensorProducer
        : public ISensorProducer
    {
    public:
        explicit TSensorProducer(TWeakPtr<TComputationTracer> tracer)
            : Tracer_(std::move(tracer))
        { }

        void CollectSensors(ISensorWriter* writer) override
        {
            if (auto tracer = Tracer_.Lock()) {
                tracer->CollectSensors(writer);
            }
        }

    private:
        const TWeakPtr<TComputationTracer> Tracer_;
    };

    const TComputationContextPtr Context_;
    const TComputationSpecPtr Spec_;
    const ISensorProducerPtr SensorProducer_;

    //! Reconfigurable.
    std::atomic<double> TraceProbability_ = 0;
    std::atomic<int> EpochsInTraceContext_ = 0;
    std::atomic<double> WallTimeHalfDecayPeriodSeconds_ = 0;

    int EpochInRoot_ = 0;
    TTraceContextPtr RootTraceContext_ = {};
    TTraceContextPtr EpochTraceContext_ = {};

    YT_DECLARE_SPIN_LOCK(TSpinLock, Lock_);
    // Guarded fields.
    TInstant FlushInstant_ = TInstant::Zero();
    THashMap<std::string, TPartState> PartStates_;
    THashMap<EEpochPartKind, TPartState> PartStatesByKind_;

    struct TActivePart
    {
        TTraceContextPtr TraceContext;
        TPartState* State = nullptr;
        TPartState* KindState = nullptr;
        EEpochPartKind Kind = EEpochPartKind::Processing;
        TDuration Duration = TDuration::Zero();
    };

    std::list<TActivePart> Parts_;

private:
    void DoReconfigure(const TDynamicPartitionTracerSpecPtr& tracerSpec)
    {
        EpochsInTraceContext_.store(tracerSpec->EpochsInTraceContext, std::memory_order::relaxed);
        TraceProbability_.store(
            GetOrDefault(
                tracerSpec->TraceProbabilityPartitionOverride,
                Context_->Partition->PartitionId,
                tracerSpec->TraceProbability),
            std::memory_order::relaxed);
        // WallTimeHalfDecayPeriod is validated in yson struct checks. But check it explicitly here to avoid division by zero.
        YT_VERIFY(tracerSpec->WallTimeHalfDecayPeriod >= TDuration::MicroSeconds(2));
        WallTimeHalfDecayPeriodSeconds_.store(tracerSpec->WallTimeHalfDecayPeriod.SecondsFloat(), std::memory_order::relaxed);
    }

    void PrepareSampledTraceContext(const TTraceContextPtr& context)
    {
        context->SetSampled();
        context->SetPropagated(false);
        context->AddTag("ytflow.computation_id", Context_->Partition->ComputationId);
        context->AddTag("ytflow.computation_class_name", Spec_->ComputationClassName);
        context->AddTag("ytflow.partition", Context_->Partition->PartitionId);
    }

    // Profiling tags are attached to CPU profiler samples as pprof labels, so that flamegraphs
    // can be sliced by computation. Unlike the sampled tracing tags above, they must be set on
    // every trace context regardless of the trace sampling probability to cover all CPU samples.
    void AddComputationProfilingTags(const TTraceContextPtr& context)
    {
        context->AddProfilingTag("ytflow.computation_id", std::string{Context_->Partition->ComputationId.Underlying()});
        context->AddProfilingTag("ytflow.computation_class_name", Spec_->ComputationClassName);
    }

    void RegisterPart(const std::string& partName, TTraceContextPtr context, EEpochPartKind kind)
    {
        auto guard = Guard(Lock_);
        Flush(guard);
        auto [it, emplaced] = PartStates_.try_emplace(partName);
        if (emplaced) {
            it->second.Timer = Context_->Profiler.WithTag("part", partName).WithMemOnly().Timer("/epoch_parts_time_distribution");
        }
        auto& kindState = PartStatesByKind_[kind];
        Parts_.push_back({std::move(context), &it->second, &kindState, kind});
    }

    void CollectSensors(ISensorWriter* writer)
    {
        auto guard = Guard(Lock_);
        Flush(guard);

        for (const auto& [partName, state] : PartStates_) {
            // Sample long unfinished parts before the registry collects timers.
            auto ongoingDuration = TDuration::Zero();
            for (const auto& part : Parts_) {
                if (part.State == &state) {
                    ongoingDuration = std::max(ongoingDuration, part.Duration);
                }
            }

            if (ongoingDuration >= TDuration::Seconds(1)) {
                state.Timer.Record(ongoingDuration);
            }

            TWithTagGuard tagGuard(writer, /*tagKey*/ "part", /*tagValue*/ partName);
            writer->AddCounter("/epoch_parts_time", state.TotalDuration.MilliSeconds());
        }
    }

    double GetWallTimeDecayCoefficient(TDuration delta, TDuration halfDecayPeriod) const
    {
        return std::pow(0.5, delta / halfDecayPeriod);
    }

    void DecayWallTime(TPartState& part, TInstant instant, TDuration halfDecayPeriod) const
    {
        part.WallTimeEma *= GetWallTimeDecayCoefficient(instant - part.WallTimeUpdateTime, halfDecayPeriod);
        part.WallTimeUpdateTime = instant;
    }

    void Flush(TGuard<TSpinLock>& guard)
    {
        YT_ASSERT(guard.WasAcquired());
        TInstant now = GetInstant();

        auto halfDecayPeriod = TDuration::Seconds(WallTimeHalfDecayPeriodSeconds_.load(std::memory_order::relaxed));

        auto incrementDurations = [&] (TActivePart* part, TInstant instant) {
            const auto delta = instant - FlushInstant_;
            part->Duration += delta;

            for (auto* state : {part->State, part->KindState}) {
                state->TotalDuration += delta;
                state->MaxDuration = std::max(state->MaxDuration, part->Duration);

                DecayWallTime(*state, instant, halfDecayPeriod);
                state->WallTimeEma += halfDecayPeriod / std::log(2.) * (1 - GetWallTimeDecayCoefficient(delta, halfDecayPeriod));
            }

            FlushInstant_ = instant;
        };

        // We account time for active span that was added most recently.
        while (!Parts_.empty()) {
            auto it = Parts_.end();
            --it;
            auto context = it->TraceContext;
            if (!context->IsFinished()) {
                if (now > FlushInstant_) {
                    incrementDurations(&*it, now);
                }
                break;
            }
            auto finishTime = context->GetStartTime() + context->GetDuration();
            if (finishTime > FlushInstant_) {
                incrementDurations(&*it, finishTime);
            }

            it->State->Timer.Record(it->Duration);
            Parts_.erase(it);
        }
        if (now > FlushInstant_) {
            FlushInstant_ = now;
        }
        // Defer spans that finished concurrently after the accounting boundary to the next flush.
        for (auto it = Parts_.begin(); it != Parts_.end();) {
            auto context = it->TraceContext;
            if (context->IsFinished() && context->GetStartTime() + context->GetDuration() <= FlushInstant_) {
                it->State->Timer.Record(it->Duration);
                Parts_.erase(it++);
            } else {
                ++it;
            }
        }
    }

    TTraceContextPtr CreateTraceContextFromCurrentWithNewTraceId(const std::string& spanName)
    {
        auto* context = TryGetCurrentTraceContext();
        if (!context) {
            return TTraceContext::NewRoot(spanName);
        }

        // NB: We manually replace trace id, because top-level trace context is used to collect
        // job's performance metrics and is active as long as job exists. By generating new trace id
        // we avoid flooding the tracing system with a huge amount of spans with the same trace id.
        auto spanContext = context->GetSpanContext();
        spanContext.TraceId = TTraceId::Create();

        auto child = New<TTraceContext>(
            spanContext,
            spanName,
            /*parentTraceContext*/ context,
            /*startTime*/ std::nullopt);
        child->SetProfilingTags(context->GetProfilingTags());
        child->SetTargetEndpoint(context->GetTargetEndpoint());
        child->SetAllocationTagList(context->GetAllocationTagList());

        return child;
    }
};

IComputationTracerPtr CreateComputationTracer(
    TComputationContextPtr context,
    TComputationSpecPtr spec,
    TDynamicPartitionTracerSpecPtr dynamicSpec)
{
    return New<TComputationTracer>(std::move(context), std::move(spec), std::move(dynamicSpec));
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow
