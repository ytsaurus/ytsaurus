#include <yt/yt/core/test_framework/framework.h>

#include <yt/yt/flow/library/cpp/common/computation.h>
#include <yt/yt/flow/library/cpp/common/flow_view.h>
#include <yt/yt/flow/library/cpp/common/spec.h>

#include <yt/yt/flow/library/cpp/computation/computation_tracer.h>

#include <yt/yt/library/profiling/solomon/registry.h>

#include <yt/yt/core/misc/collection_helpers.h>
#include <yt/yt/core/profiling/timing.h>
#include <yt/yt/core/tracing/trace_context.h>

#include <yt/yt/core/ytree/convert.h>
#include <yt/yt/core/ytree/fluent.h>

namespace NYT::NFlow {
namespace {

using namespace std::literals::chrono_literals;
using namespace NConcurrency;
using namespace NProfiling;
using namespace NTracing;
using namespace NYTree;

////////////////////////////////////////////////////////////////////////////////

TEST(TComputationTracerTest, InputAndOutputWaitsKeepTheirInheritedKinds)
{
    auto context = New<TComputationContext>();
    context->Partition = New<TPartition>();
    auto tracer = CreateComputationTracer(context, New<TComputationSpec>(), New<TDynamicPartitionTracerSpec>());
    {
        TTraceContextGuard epoch(tracer->StartEpochTraceContext(1));
        {
            TTraceContextGuard input(tracer->CreateEpochPartTraceContext("InputWait", EEpochPartKind::WaitingForInput));
            TTraceContextGuard inherited(tracer->CreateEpochPartTraceContext("InputChild"));
            TDelayedExecutor::WaitForDuration(20ms);
        }
        {
            TTraceContextGuard output(tracer->CreateEpochPartTraceContext("OutputWait", EEpochPartKind::WaitingForOutput));
            TTraceContextGuard inherited(tracer->CreateEpochPartTraceContext("OutputChild"));
            TDelayedExecutor::WaitForDuration(20ms);
        }
    }
    auto times = tracer->GetPartStatesByKind();
    auto parts = tracer->GetPartStates();
    EXPECT_EQ(times[EEpochPartKind::WaitingForInput].TotalDuration,
        parts.at("InputWait").TotalDuration + parts.at("InputChild").TotalDuration);
    EXPECT_EQ(times[EEpochPartKind::WaitingForOutput].TotalDuration,
        parts.at("OutputWait").TotalDuration + parts.at("OutputChild").TotalDuration);
    EXPECT_GE(times[EEpochPartKind::WaitingForInput].TotalDuration, 20ms);
    EXPECT_GE(times[EEpochPartKind::WaitingForOutput].TotalDuration, 20ms);
    EXPECT_EQ(times[EEpochPartKind::Waiting].TotalDuration, TDuration::Zero());
    EXPECT_EQ(times[EEpochPartKind::Processing].TotalDuration, parts.at("Unknown").TotalDuration);
}

TEST(TComputationTracerTest, ExplicitKindsAcrossEpochs)
{
    auto context = New<TComputationContext>();
    context->Partition = New<TPartition>();
    auto tracer = CreateComputationTracer(context, New<TComputationSpec>(), New<TDynamicPartitionTracerSpec>());
    {
        TTraceContextGuard epoch(tracer->StartEpochTraceContext(1));
        TTraceContextGuard waiting(tracer->CreateEpochPartTraceContext("PreviousWait", EEpochPartKind::Waiting));
        TDelayedExecutor::WaitForDuration(20ms);
    }
    {
        TTraceContextGuard epoch(tracer->StartEpochTraceContext(2));
        {
            TTraceContextGuard outer(tracer->CreateEpochPartTraceContext("AnyName", EEpochPartKind::Waiting));
            {
                TTraceContextGuard inner(tracer->CreateEpochPartTraceContext("Input.Fetch", EEpochPartKind::Processing));
                TDelayedExecutor::WaitForDuration(20ms);
            }
            TDelayedExecutor::WaitForDuration(20ms);
        }
    }
    auto timing = tracer->GetPartStatesByKind();
    auto live = tracer->GetPartStates();
    EXPECT_EQ(timing[EEpochPartKind::Waiting].TotalDuration, live.at("AnyName").TotalDuration + live.at("PreviousWait").TotalDuration);
    EXPECT_EQ(timing[EEpochPartKind::Processing].TotalDuration,
        live.at("Input.Fetch").TotalDuration + live.at("Unknown").TotalDuration);
    EXPECT_GT(live.at("PreviousWait").TotalDuration, TDuration::Zero());
    EXPECT_GT(timing[EEpochPartKind::Processing].TotalDuration, TDuration::Zero());
}

TEST(TComputationTracerTest, ReadingTotalsDoesNotConsumeOrResetThem)
{
    auto context = New<TComputationContext>();
    context->Partition = New<TPartition>();
    auto tracer = CreateComputationTracer(context, New<TComputationSpec>(), New<TDynamicPartitionTracerSpec>());
    {
        TTraceContextGuard init(tracer->CreateInitTraceContext());
        TDelayedExecutor::WaitForDuration(20ms);
    }
    auto init = tracer->GetPartStatesByKind();
    EXPECT_EQ(init[EEpochPartKind::Processing].TotalDuration, tracer->GetPartStates().at("Init").TotalDuration);
    EXPECT_EQ(init[EEpochPartKind::Waiting].TotalDuration, TDuration::Zero());
    {
        TTraceContextGuard epoch(tracer->StartEpochTraceContext(1));
        TTraceContextGuard processing(tracer->CreateEpochPartTraceContext("Work"));
        auto first = tracer->GetPartStatesByKind();
        TDelayedExecutor::WaitForDuration(20ms);
        auto second = tracer->GetPartStatesByKind();
        EXPECT_GE(first[EEpochPartKind::Processing].TotalDuration, init[EEpochPartKind::Processing].TotalDuration);
        EXPECT_GE(second[EEpochPartKind::Processing].TotalDuration - first[EEpochPartKind::Processing].TotalDuration, 20ms);
        TTraceContextGuard waiting(tracer->CreateEpochPartTraceContext("Backoff", EEpochPartKind::Waiting));
        TDelayedExecutor::WaitForDuration(20ms);
    }
    auto beforeNextEpoch = tracer->GetPartStatesByKind();
    {
        TTraceContextGuard epoch(tracer->StartEpochTraceContext(2));
        auto next = tracer->GetPartStatesByKind();
        EXPECT_GE(next[EEpochPartKind::Processing].TotalDuration, beforeNextEpoch[EEpochPartKind::Processing].TotalDuration);
        EXPECT_EQ(next[EEpochPartKind::Waiting].TotalDuration, beforeNextEpoch[EEpochPartKind::Waiting].TotalDuration);
    }
    auto totals = tracer->GetPartStatesByKind();
    auto repeated = tracer->GetPartStatesByKind();
    EXPECT_EQ(totals[EEpochPartKind::Processing].TotalDuration, repeated[EEpochPartKind::Processing].TotalDuration);
    EXPECT_EQ(totals[EEpochPartKind::Waiting].TotalDuration, repeated[EEpochPartKind::Waiting].TotalDuration);
    auto parts = tracer->GetPartStates();
    EXPECT_EQ(totals[EEpochPartKind::Processing].TotalDuration,
        parts.at("Init").TotalDuration + parts.at("Unknown").TotalDuration + parts.at("Work").TotalDuration);
    EXPECT_EQ(totals[EEpochPartKind::Waiting].TotalDuration, parts.at("Backoff").TotalDuration);
}

TEST(TComputationTracerTest, KindStatisticsKeepTotalsWhileDecayingWallTime)
{
    auto context = New<TComputationContext>();
    context->Partition = New<TPartition>();
    auto dynamicSpec = New<TDynamicPartitionTracerSpec>();
    dynamicSpec->WallTimeHalfDecayPeriod = TDuration::MilliSeconds(200);
    auto tracer = CreateComputationTracer(context, New<TComputationSpec>(), dynamicSpec);
    EXPECT_TRUE(tracer->GetPartStatesByKind().empty());
    {
        TTraceContextGuard epoch(tracer->StartEpochTraceContext(1));
        TDelayedExecutor::WaitForDuration(20ms);
    }
    auto first = tracer->GetPartStatesByKind().at(EEpochPartKind::Processing);
    EXPECT_GT(first.WallTimeEma, TDuration::Zero());
    EXPECT_GE(first.MaxDuration, TDuration::MilliSeconds(20));
    TDelayedExecutor::WaitForDuration(20ms);
    auto second = tracer->GetPartStatesByKind().at(EEpochPartKind::Processing);
    EXPECT_EQ(first.TotalDuration, second.TotalDuration);
    EXPECT_EQ(first.MaxDuration, second.MaxDuration);
    EXPECT_LT(second.WallTimeEma, first.WallTimeEma);
    auto decay = std::pow(0.5, (second.WallTimeUpdateTime - first.WallTimeUpdateTime) / dynamicSpec->WallTimeHalfDecayPeriod);
    EXPECT_NEAR(second.WallTimeEma / first.WallTimeEma, decay, 1e-3);
}

TEST(TComputationTracerTest, InheritedKindsAndOverrides)
{
    auto context = New<TComputationContext>();
    context->Partition = New<TPartition>();
    auto tracer = CreateComputationTracer(context, New<TComputationSpec>(), New<TDynamicPartitionTracerSpec>());
    {
        TTraceContextGuard epoch(tracer->StartEpochTraceContext(1));
        TTraceContextGuard outer(tracer->CreateEpochPartTraceContext("Wait", EEpochPartKind::Waiting));
        {
            TTraceContextGuard inherited(tracer->CreateEpochPartTraceContext("Inherited"));
            TDelayedExecutor::WaitForDuration(20ms);
            {
                TTraceContextGuard processing(tracer->CreateEpochPartTraceContext("Override", EEpochPartKind::Processing));
                TTraceContextGuard child(tracer->CreateEpochPartTraceContext("ProcessingChild"));
                TDelayedExecutor::WaitForDuration(20ms);
            }
            TDelayedExecutor::WaitForDuration(20ms);
        }
        TTraceContextGuard sibling(tracer->CreateEpochPartTraceContext("WaitingSibling", std::nullopt));
        TDelayedExecutor::WaitForDuration(20ms);
    }
    auto times = tracer->GetPartStatesByKind();
    auto parts = tracer->GetPartStates();
    EXPECT_EQ(times[EEpochPartKind::Waiting].TotalDuration,
        parts.at("Wait").TotalDuration + parts.at("Inherited").TotalDuration + parts.at("WaitingSibling").TotalDuration);
    EXPECT_EQ(times[EEpochPartKind::Processing].TotalDuration,
        parts.at("Unknown").TotalDuration + parts.at("Override").TotalDuration + parts.at("ProcessingChild").TotalDuration);
    EXPECT_GT(parts.at("Inherited").TotalDuration, TDuration::Zero());
    EXPECT_GT(parts.at("ProcessingChild").TotalDuration, TDuration::Zero());
}

TEST(TComputationTracerTest, FiberWaitOnAvailableWorkIsProcessing)
{
    auto context = New<TComputationContext>();
    context->Partition = New<TPartition>();
    auto tracer = CreateComputationTracer(context, New<TComputationSpec>(), New<TDynamicPartitionTracerSpec>());
    {
        TTraceContextGuard epoch(tracer->StartEpochTraceContext(1));
        TTraceContextGuard fetch(tracer->CreateEpochPartTraceContext("Input.Fetch"));
        {
            TTraceContextGuard io(tracer->CreateEpochPartTraceContext("Read"));
            WaitFor(TDelayedExecutor::MakeDelayed(20ms)).ThrowOnError();
        }
        {
            TTraceContextGuard localThrottle(tracer->CreateEpochPartTraceContext("LocalThrottle"));
            TDelayedExecutor::WaitForDuration(20ms);
        }
    }
    auto times = tracer->GetPartStatesByKind();
    auto parts = tracer->GetPartStates();
    EXPECT_EQ(times[EEpochPartKind::Waiting].TotalDuration, TDuration::Zero());
    EXPECT_EQ(times[EEpochPartKind::Processing].TotalDuration,
        parts.at("Unknown").TotalDuration + parts.at("Input.Fetch").TotalDuration +
            parts.at("Read").TotalDuration + parts.at("LocalThrottle").TotalDuration);
    EXPECT_GE(parts.at("Read").TotalDuration, 20ms);
    EXPECT_GE(parts.at("LocalThrottle").TotalDuration, 20ms);
}

TEST(TComputationTracerTest, RepeatedNameInheritsPerSpan)
{
    auto context = New<TComputationContext>();
    context->Partition = New<TPartition>();
    auto tracer = CreateComputationTracer(context, New<TComputationSpec>(), New<TDynamicPartitionTracerSpec>());
    {
        TTraceContextGuard epoch(tracer->StartEpochTraceContext(1));
        TTraceContextGuard processing(tracer->CreateEpochPartTraceContext("SameName"));
        TDelayedExecutor::WaitForDuration(20ms);
    }
    auto first = tracer->GetPartStatesByKind();
    auto previous = tracer->GetPartStates();
    EXPECT_EQ(first[EEpochPartKind::Waiting].TotalDuration, TDuration::Zero());
    EXPECT_GT(previous.at("SameName").TotalDuration, TDuration::Zero());
    {
        TTraceContextGuard epoch(tracer->StartEpochTraceContext(2));
        TTraceContextGuard waiting(tracer->CreateEpochPartTraceContext("Wait", EEpochPartKind::Waiting));
        TTraceContextGuard inherited(tracer->CreateEpochPartTraceContext("SameName"));
        TDelayedExecutor::WaitForDuration(20ms);
    }
    auto second = tracer->GetPartStatesByKind();
    auto parts = tracer->GetPartStates();
    EXPECT_EQ(second[EEpochPartKind::Waiting].TotalDuration,
        parts.at("Wait").TotalDuration + parts.at("SameName").TotalDuration - previous.at("SameName").TotalDuration);
    EXPECT_EQ(second[EEpochPartKind::Processing].TotalDuration - first[EEpochPartKind::Processing].TotalDuration, parts.at("Unknown").TotalDuration - previous.at("Unknown").TotalDuration);
}

TEST(TComputationTracerTest, InheritsFromSelectedParentNotLastActivePart)
{
    auto context = New<TComputationContext>();
    context->Partition = New<TPartition>();
    auto tracer = CreateComputationTracer(context, New<TComputationSpec>(), New<TDynamicPartitionTracerSpec>());
    {
        auto epoch = tracer->StartEpochTraceContext(1);
        TTraceContextFinishGuard epochFinish(epoch);
        TTraceContextFinishGuard waiting(tracer->CreateEpochPartTraceContext("Wait", EEpochPartKind::Waiting));
        TTraceContextGuard foreign(TTraceContext::NewRoot("Unrelated"));
        auto child = tracer->CreateEpochPartTraceContext("DefaultProcessing");
        EXPECT_EQ(child->GetParentSpanId(), epoch->GetSpanId());
        TTraceContextGuard childGuard(child);
        TDelayedExecutor::WaitForDuration(20ms);
    }
    auto times = tracer->GetPartStatesByKind();
    auto parts = tracer->GetPartStates();
    EXPECT_EQ(times[EEpochPartKind::Waiting].TotalDuration, parts.at("Wait").TotalDuration);
    EXPECT_EQ(times[EEpochPartKind::Processing].TotalDuration, parts.at("Unknown").TotalDuration + parts.at("DefaultProcessing").TotalDuration);
    EXPECT_GT(parts.at("DefaultProcessing").TotalDuration, TDuration::Zero());
}

TEST(TComputationTracerTest, Simple)
{
    GetInstant(); // Takes 50ms to initialize at first call.

    TComputationContextPtr context = New<TComputationContext>();
    context->Partition = New<TPartition>();
    context->Profiler = TProfiler{};
    TComputationSpecPtr spec = New<TComputationSpec>();
    TDynamicPartitionTracerSpecPtr dynamicSpec = New<TDynamicPartitionTracerSpec>();
    auto tracer = CreateComputationTracer(context, spec, dynamicSpec);
    {
        auto initTraceContextGuard = TTraceContextGuard(tracer->CreateInitTraceContext());
        TDelayedExecutor::WaitForDuration(200ms);
    }
    {
        TTraceContextGuard epochTraceGuard(tracer->StartEpochTraceContext(10));
        {
            TTraceContextGuard traceGuard(tracer->CreateEpochPartTraceContext("WaitInput", EEpochPartKind::Waiting));
            TDelayedExecutor::WaitForDuration(100ms);
        }
        {
            TTraceContextGuard traceGuard(tracer->CreateEpochPartTraceContext("Map"));
            TDelayedExecutor::WaitForDuration(100ms);
            {
                TTraceContextGuard traceGuard(tracer->CreateEpochPartTraceContext("SubMap"));
                TDelayedExecutor::WaitForDuration(100ms);
            }
            TDelayedExecutor::WaitForDuration(100ms);
        }
    }
    {
        TTraceContextGuard epochTraceGuard(tracer->StartEpochTraceContext(11));
        {
            TTraceContextGuard traceGuard(tracer->CreateEpochPartTraceContext("Finish"));
            TDelayedExecutor::WaitForDuration(300ms);
        }
    }

// Do not test timings with sanitizers.
#if !defined(_san_enabled_)
    static const TDuration threshold = 50ms;
    static auto near = [] (TDuration expected) {
        return [=] (TDuration actual) {
            return (expected - threshold < actual) && (actual < expected + threshold);
        };
    };

    auto states = tracer->GetPartStates();
    EXPECT_PRED1(near(200ms), states["Init"].TotalDuration);
    EXPECT_PRED1(near(100ms), states["WaitInput"].TotalDuration);
    EXPECT_PRED1(near(200ms), states["Map"].TotalDuration);
    EXPECT_PRED1(near(100ms), states["SubMap"].TotalDuration);
    EXPECT_PRED1(near(300ms), states["Finish"].TotalDuration);

    EXPECT_PRED1(near(300ms), states["Finish"].MaxDuration);
#endif
}

#if !defined(_san_enabled_)
TEST(TComputationTracerTest, WallTime)
{
    GetInstant(); // Takes 50ms to initialize at first call.

    TComputationContextPtr context = New<TComputationContext>();
    context->Partition = New<TPartition>();
    context->Profiler = TProfiler{};
    TComputationSpecPtr spec = New<TComputationSpec>();
    auto tracer = CreateComputationTracer(context, spec, New<TDynamicPartitionTracerSpec>());

    auto tracerDynamicSpec = New<TDynamicPartitionTracerSpec>();
    tracerDynamicSpec->WallTimeHalfDecayPeriod = 200ms;
    tracer->Reconfigure(tracerDynamicSpec);

    {
        TTraceContextGuard traceGuard(tracer->CreateInitTraceContext());
        TDelayedExecutor::WaitForDuration(200ms);
    }

    {
        auto epochTraceContext = tracer->StartEpochTraceContext(10);

        auto states = tracer->GetPartStates();
        EXPECT_LE(100ms, states["Init"].WallTimeEma);
        EXPECT_LE(states["Init"].WallTimeEma, 200ms);

        TTraceContextGuard traceGuard(tracer->CreateEpochPartTraceContext("WaitInput", EEpochPartKind::Waiting));
        TDelayedExecutor::WaitForDuration(200ms);

        states = tracer->GetPartStates();
        // Test decay of old.
        EXPECT_LE(50ms, states["Init"].WallTimeEma);
        EXPECT_LE(states["Init"].WallTimeEma, 100ms);

        // New.
        EXPECT_LE(100ms, states["WaitInput"].WallTimeEma);
        EXPECT_LE(states["WaitInput"].WallTimeEma, 200ms);
    }
}
#endif

TEST(TComputationTracerTest, RepeatedPartName)
{
    GetInstant();

    TComputationContextPtr context = New<TComputationContext>();
    context->Partition = New<TPartition>();
    context->Profiler = TProfiler{};
    TComputationSpecPtr spec = New<TComputationSpec>();
    auto tracer = CreateComputationTracer(context, spec, New<TDynamicPartitionTracerSpec>());

    auto startedAt = GetInstant();
    TDuration previous;
    TDuration maxDuration;
    {
        TTraceContextGuard epochTraceGuard(tracer->StartEpochTraceContext(10));
        for (int i = 0; i < 3; ++i) {
            {
                TTraceContextGuard traceGuard(tracer->CreateEpochPartTraceContext("Accounting"));
                TDelayedExecutor::WaitForDuration(100ms);
            }
            auto total = tracer->GetPartStates().at("Accounting").TotalDuration;
            EXPECT_GE(total - previous, 100ms);
            maxDuration = std::max(maxDuration, total - previous);
            previous = total;
        }
    }

    auto elapsed = GetInstant() - startedAt;
    auto accounting = tracer->GetPartStates().at("Accounting");
    EXPECT_EQ(accounting.TotalDuration, previous);
    EXPECT_LE(accounting.TotalDuration, elapsed + 50ms);
    EXPECT_EQ(accounting.MaxDuration, maxDuration);
}

TEST(TComputationTracerTest, Hierarchy)
{
    TComputationContextPtr context = New<TComputationContext>();
    context->Partition = New<TPartition>();
    context->Profiler = TProfiler{};
    TComputationSpecPtr spec = New<TComputationSpec>();
    TDynamicPartitionTracerSpecPtr dynamicSpec = New<TDynamicPartitionTracerSpec>();
    auto tracer = CreateComputationTracer(context, spec, dynamicSpec);

    for ([[maybe_unused]] int k = 0; k < 2; ++k) {
        auto epochTraceContext = tracer->StartEpochTraceContext(10);
        EXPECT_EQ(epochTraceContext->GetSpanName(), "YTFlow.Worker.Computation.Epoch");
        TTraceContextGuard epochTraceGuard(epochTraceContext);
        for ([[maybe_unused]] int i = 0; i < 2; ++i) {
            auto traceContext = tracer->CreateEpochPartTraceContext("Sync");
            EXPECT_EQ(traceContext->GetParentSpanId(), epochTraceContext->GetSpanId());
            EXPECT_EQ(traceContext->GetSpanName(), "YTFlow.Worker.Computation.Epoch.Sync");
            TTraceContextGuard traceGuard(traceContext);
            for ([[maybe_unused]] int j = 0; j < 2; ++j) {
                auto childTraceContext = tracer->CreateEpochPartTraceContext("A");
                EXPECT_EQ(childTraceContext->GetParentSpanId(), traceContext->GetSpanId());
                EXPECT_EQ(childTraceContext->GetSpanName(), "YTFlow.Worker.Computation.Epoch.Sync.A");
                TTraceContextGuard traceGuard(childTraceContext);
            }
        }
    }
}

////////////////////////////////////////////////////////////////////////////////

class TComputationTracerMetricsTest
    : public ::testing::Test
{
protected:
    const TSolomonRegistryPtr Registry_ = New<TSolomonRegistry>();

    IComputationTracerPtr Tracer_;

    void SetUp() override
    {
        GetInstant();
        Registry_->SetWindowSize(12);
        auto context = New<TComputationContext>();
        context->Partition = New<TPartition>();
        context->Profiler = TProfiler(Registry_, "/test").WithTag(/*name*/ "computation", /*value*/ "Test");
        Tracer_ = CreateComputationTracer(context, New<TComputationSpec>(), New<TDynamicPartitionTracerSpec>());
        // The first collection registers the producer for subsequent collections.
        Registry_->Collect();
    }

    double ReadMax(const std::string& partName)
    {
        return ConvertTo<double>(BuildYsonStringFluently().Do([&] (TFluentAny fluent) {
            Registry_->ReadRecentSensorValues(
                "yt/test/epoch_parts_time_distribution",
                {{"computation", "Test"}, {"part", partName}},
                {.SummaryPolicy = ESummaryPolicy::Max},
                fluent);
        }));
    }

    IMapNodePtr ReadDistribution(const std::string& partName)
    {
        return ConvertToNode(BuildYsonStringFluently().Do([&] (TFluentAny fluent) {
            Registry_->ReadRecentSensorValues(
                "yt/test/epoch_parts_time_distribution",
                {{"computation", "Test"}, {"part", partName}},
                /*options*/ {},
                fluent);
        }))->AsMap();
    }

    i64 ReadTotalTime(const std::string& partName)
    {
        return ConvertTo<i64>(BuildYsonStringFluently().Do([&] (TFluentAny fluent) {
            Registry_->ReadRecentSensorValues(
                "yt/test/epoch_parts_time",
                {{"computation", "Test"}, {"part", partName}},
                /*options*/ {},
                fluent);
        }));
    }
};

TEST_F(TComputationTracerMetricsTest, NestedPartsReportExclusiveDuration)
{
    {
        TTraceContextGuard epoch(Tracer_->StartEpochTraceContext(1));
        TDelayedExecutor::WaitForDuration(20ms);
        {
            TTraceContextGuard outer(Tracer_->CreateEpochPartTraceContext("Outer"));
            TDelayedExecutor::WaitForDuration(20ms);
            {
                TTraceContextGuard inner(Tracer_->CreateEpochPartTraceContext("Inner"));
                TDelayedExecutor::WaitForDuration(20ms);
            }
            TDelayedExecutor::WaitForDuration(20ms);
        }
        TDelayedExecutor::WaitForDuration(20ms);
    }

    auto states = Tracer_->GetPartStates();
    Registry_->Collect();

    for (auto partName : {"Unknown", "Outer", "Inner"}) {
        const auto& state = GetOrCrash(states, partName);
        EXPECT_GT(state.TotalDuration, TDuration::Zero());
        EXPECT_EQ(state.MaxDuration, state.TotalDuration);
        EXPECT_DOUBLE_EQ(ReadMax(partName), state.TotalDuration.SecondsFloat());
        EXPECT_EQ(ReadTotalTime(partName), state.TotalDuration.MilliSeconds());
    }
}

TEST_F(TComputationTracerMetricsTest, RepeatedPartsReportOneSamplePerOccurrence)
{
    {
        TTraceContextGuard epoch(Tracer_->StartEpochTraceContext(1));
        for (auto duration : {20ms, 40ms, 60ms}) {
            TTraceContextGuard part(Tracer_->CreateEpochPartTraceContext("Accounting"));
            TDelayedExecutor::WaitForDuration(duration);
        }
    }

    Registry_->Collect();
    auto state = GetOrCrash(Tracer_->GetPartStates(), "Accounting");
    auto distribution = ReadDistribution("Accounting");
    EXPECT_GT(state.TotalDuration, TDuration::Zero());
    EXPECT_EQ(distribution->GetChildValueOrThrow<ui64>("count"), 3u);
    EXPECT_DOUBLE_EQ(distribution->GetChildValueOrThrow<double>("sum"), state.TotalDuration.SecondsFloat());
    EXPECT_DOUBLE_EQ(distribution->GetChildValueOrThrow<double>("max"), state.MaxDuration.SecondsFloat());
    EXPECT_EQ(ReadTotalTime("Accounting"), state.TotalDuration.MilliSeconds());

    Registry_->Collect();
    distribution = ReadDistribution("Accounting");
    EXPECT_EQ(distribution->GetChildValueOrThrow<ui64>("count"), 0u);
    EXPECT_DOUBLE_EQ(distribution->GetChildValueOrThrow<double>("sum"), 0.0);
}

TEST_F(TComputationTracerMetricsTest, PartFinishedUnderActivePart)
{
    TTraceContextGuard epoch(Tracer_->StartEpochTraceContext(1));
    TTraceContextFinishGuard first(Tracer_->CreateEpochPartTraceContext("First"));
    TDelayedExecutor::WaitForDuration(20ms);
    TTraceContextGuard second(Tracer_->CreateEpochPartTraceContext("Second"));
    first.Release();

    auto state = GetOrCrash(Tracer_->GetPartStates(), "First");
    Registry_->Collect();
    EXPECT_GT(state.TotalDuration, TDuration::Zero());
    EXPECT_EQ(state.MaxDuration, state.TotalDuration);
    EXPECT_DOUBLE_EQ(ReadMax("First"), state.TotalDuration.SecondsFloat());

    Registry_->Collect();
    EXPECT_DOUBLE_EQ(ReadMax("First"), 0.0);
}

TEST_F(TComputationTracerMetricsTest, PartFinishedAfterFlushBoundary)
{
    auto epoch = Tracer_->StartEpochTraceContext(1);
    auto first = Tracer_->CreateEpochPartTraceContext("First");
    auto second = Tracer_->CreateEpochPartTraceContext("Second");
    auto firstState = GetOrCrash(Tracer_->GetPartStates(), "First");

    // Model observing a finish after the accounting instant without depending on thread scheduling.
    auto secondFinishTime = GetCpuInstant() + DurationToCpuDuration(1min);
    auto firstFinishTime = secondFinishTime + DurationToCpuDuration(1s);
    first->Finish(firstFinishTime);
    Registry_->Collect();
    EXPECT_EQ(ReadDistribution("First")->GetChildValueOrThrow<ui64>("count"), ReadTotalTime("First") >= 1000 ? 1u : 0u);

    second->Finish(secondFinishTime);
    epoch->Finish(firstFinishTime);
    Registry_->Collect();
    auto expectedDuration = firstState.TotalDuration + CpuDurationToDuration(firstFinishTime - secondFinishTime);
    auto distribution = ReadDistribution("First");
    EXPECT_EQ(distribution->GetChildValueOrThrow<ui64>("count"), 1u);
    auto sum = distribution->GetChildValueOrThrow<double>("sum");
    EXPECT_NEAR(sum, expectedDuration.SecondsFloat(), 0.001);
    EXPECT_DOUBLE_EQ(distribution->GetChildValueOrThrow<double>("max"), sum);
    EXPECT_NEAR(ReadTotalTime("First") / 1000.0, sum, 0.001);

    Registry_->Collect();
    EXPECT_EQ(ReadDistribution("First")->GetChildValueOrThrow<ui64>("count"), 0u);
}

TEST_F(TComputationTracerMetricsTest, UnfinishedPartReportsGrowingMaximum)
{
    TTraceContextGuard epoch(Tracer_->StartEpochTraceContext(1));
    double previousMax = 0.0;
    i64 previousTotal = 0;
    {
        TTraceContextGuard part(Tracer_->CreateEpochPartTraceContext("Work"));
        TDelayedExecutor::WaitForDuration(250ms);

        Registry_->Collect();
        EXPECT_EQ(ReadDistribution("Work")->GetChildValueOrThrow<ui64>("count"), ReadTotalTime("Work") >= 1000 ? 1u : 0u);

        TDelayedExecutor::WaitForDuration(850ms);

        Registry_->Collect();
        previousMax = ReadMax("Work");
        EXPECT_GE(previousMax, 1.0);
        previousTotal = ReadTotalTime("Work");
        EXPECT_GE(previousTotal, 1000);
        EXPECT_NEAR(previousTotal / 1000.0, previousMax, 0.001);

        for (int index = 0; index < 3; ++index) {
            TDelayedExecutor::WaitForDuration(100ms);
            Registry_->Collect();
            auto currentMax = ReadMax("Work");
            EXPECT_GT(currentMax, previousMax);
            previousMax = currentMax;
            auto currentTotal = ReadTotalTime("Work");
            EXPECT_GT(currentTotal, previousTotal);
            EXPECT_NEAR(currentTotal / 1000.0, currentMax, 0.001);
            previousTotal = currentTotal;
            EXPECT_DOUBLE_EQ(ReadMax("Unknown"), 0.0);
        }
    }

    auto state = GetOrCrash(Tracer_->GetPartStates(), "Work");
    Registry_->Collect();
    EXPECT_GE(ReadMax("Work"), previousMax);
    EXPECT_DOUBLE_EQ(ReadMax("Work"), state.TotalDuration.SecondsFloat());
    EXPECT_EQ(ReadTotalTime("Work"), state.TotalDuration.MilliSeconds());

    Registry_->Collect();
    EXPECT_DOUBLE_EQ(ReadMax("Work"), 0.0);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace
} // namespace NYT::NFlow
