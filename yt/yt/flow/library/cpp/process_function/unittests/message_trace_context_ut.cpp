#include <yt/yt/flow/library/cpp/common/message_trace_context.h>

#include <yt/yt/flow/library/cpp/process_function/host/private.h>

#include <yt/yt/core/misc/finally.h>

#include <yt/yt/core/test_framework/framework.h>

#include <yt/yt/core/tracing/allocation_tags.h>

#include <yt/yt/library/tracing/tracer.h>

namespace NYT::NFlow::NTesting {
namespace {

using namespace NTracing;

////////////////////////////////////////////////////////////////////////////////

constexpr TStringBuf SampledParent = "00-0123456789abcdef0123456789abcdef-0123456789abcdef-01";
constexpr TStringBuf UnsampledParent = "00-0123456789abcdef0123456789abcdef-0123456789abcdef-00";

TEST(TMessageTraceContextTest, DisabledUserScopeRetainsCpuAndTags)
{
    auto epoch = TTraceContext::NewRoot("Epoch");
    epoch->SetSampled(true);
    epoch->AddProfilingTag("phase", std::string("epoch"));
    epoch->SetAllocationTag("phase", std::string("epoch"));
    epoch->AddLoggingTag("EpochId", 42);
    TCurrentTraceContextGuard epochGuard(epoch);
    TTraceContextPtr disabled;
    EXPECT_THROW_WITH_SUBSTRING(([&] {
        auto guard = NFlow::NDetail::CreateUserCodeTraceContextGuard();
        disabled = TryGetCurrentTraceContext();
        ASSERT_TRUE(disabled);
        EXPECT_NE(disabled, epoch);
        EXPECT_FALSE(disabled->IsRecorded());
        EXPECT_FALSE(disabled->IsSampled());
        EXPECT_EQ(disabled->GetProfilingTags(), epoch->GetProfilingTags());
        EXPECT_EQ(disabled->GetAllocationTagList(), epoch->GetAllocationTagList());
        EXPECT_EQ(disabled->GetLoggingTags().GetPayload(), epoch->GetLoggingTags().GetPayload());
        const auto cpu = epoch->GetElapsedCpuTime();
        constexpr NProfiling::TCpuDuration Delta = 100;
        disabled->IncrementElapsedCpuTime(Delta);
        EXPECT_EQ(epoch->GetElapsedCpuTime(), cpu + Delta);
        {
            TChildTraceContextGuard child("NoMessageTrace");
            EXPECT_EQ(TryGetCurrentTraceContext(), disabled.Get());
        }
        {
            auto message = TryCreateMessageTraceContextGuard("Message", SampledParent);
            ASSERT_TRUE(message);
            auto* parent = TryGetCurrentTraceContext();
            TChildTraceContextGuard child("Decode");
            ASSERT_NE(TryGetCurrentTraceContext(), parent);
            EXPECT_TRUE(TryGetCurrentTraceContext()->IsSampled());
            EXPECT_EQ(TryGetCurrentTraceContext()->GetParentSpanId(), parent->GetSpanId());
        }
        EXPECT_EQ(TryGetCurrentTraceContext(), disabled.Get());
        THROW_ERROR_EXCEPTION("User callback failed");
    }()),
        "User callback failed");
    ASSERT_TRUE(disabled);
    EXPECT_TRUE(disabled->IsFinished());
    EXPECT_EQ(TryGetCurrentTraceContext(), epoch.Get());
    EXPECT_TRUE(epoch->IsSampled());
    EXPECT_FALSE(epoch->IsFinished());
}

TEST(TMessageTraceContextTest, RespectsParentSampling)
{
    auto ambient = TTraceContext::NewRoot("Ambient");
    TCurrentTraceContextGuard ambientGuard(ambient);
    for (auto traceParent : {TStringBuf{}, TStringBuf("invalid"), UnsampledParent}) {
        EXPECT_FALSE(TryCreateMessageTraceContext("ProcessMessage", traceParent));
        {
            auto guard = TryCreateMessageTraceContextGuard("ProcessMessage", traceParent);
            EXPECT_FALSE(guard);
            EXPECT_EQ(TryGetCurrentTraceContext(), ambient.Get());
        }
        EXPECT_EQ(TryGetCurrentTraceContext(), ambient.Get());
        EXPECT_FALSE(ambient->IsFinished());
    }

    TSpanContext parent;
    ASSERT_TRUE(TryParseTraceParent(SampledParent, parent));
    auto scope = TryCreateMessageTraceContext("ProcessMessage", SampledParent);
    ASSERT_TRUE(scope);
    TTraceContextGuard scopeGuard(scope);
    ASSERT_TRUE(TryGetCurrentTraceContext());
    EXPECT_TRUE(TryGetCurrentTraceContext()->IsSampled());
    EXPECT_EQ(TryGetCurrentTraceContext()->GetTraceId(), parent.TraceId);
    EXPECT_EQ(TryGetCurrentTraceContext()->GetParentSpanId(), parent.SpanId);

    TSpanContext propagated;
    ASSERT_TRUE(TryParseTraceParent(FormatTraceParent(scope->GetSpanContext()), propagated));
    EXPECT_EQ(propagated.TraceId, parent.TraceId);
    EXPECT_NE(propagated.SpanId, parent.SpanId);
    EXPECT_TRUE(propagated.Sampled);
}

TEST(TMessageTraceContextTest, ForcesSampling)
{
    TSpanContext parent;
    ASSERT_TRUE(TryParseTraceParent(UnsampledParent, parent));
    {
        auto guard = TryCreateMessageTraceContextGuard("ProcessMessage", UnsampledParent, EMessageTraceSampling::Force);
        ASSERT_TRUE(guard);
        ASSERT_TRUE(TryGetCurrentTraceContext());
        EXPECT_TRUE(TryGetCurrentTraceContext()->IsSampled());
        EXPECT_EQ(TryGetCurrentTraceContext()->GetTraceId(), parent.TraceId);
        EXPECT_EQ(TryGetCurrentTraceContext()->GetParentSpanId(), parent.SpanId);
    }
    {
        auto guard = TryCreateMessageTraceContextGuard("ProcessMessage", {}, EMessageTraceSampling::Force);
        ASSERT_TRUE(guard);
        ASSERT_TRUE(TryGetCurrentTraceContext());
        EXPECT_TRUE(TryGetCurrentTraceContext()->IsSampled());
        EXPECT_EQ(TryGetCurrentTraceContext()->GetParentSpanId(), InvalidSpanId);
    }
    auto invalid = TryCreateMessageTraceContext("ProcessMessage", "invalid", EMessageTraceSampling::Force);
    EXPECT_FALSE(invalid);
}

TEST(TMessageTraceContextTest, RejectsMalformedTraceParents)
{
    for (TStringBuf traceParent : {
            "00-0123456789abcdef0123456789abcdef-0123456789abcdef-+1",
            "+0-0123456789abcdef0123456789abcdef-0123456789abcdef-01",
            "00-0123456789abcdef0123456789abcdef-+123456789abcdef-01",
            "00-0123456789abcdef0123456789abcdef-0123456789abcdef-aB",
            "00-0123456789abcdef0123456789abcdef-0123456789abcdef-01-extra",
            "00-0123456789abcdef0123456789abcde-00123456789abcdef-01",
            "00-0123456789abcdef-123456789abcdef-0123456789abcdef-01",
         }) {
        auto scope = TryCreateMessageTraceContext("ProcessMessage", traceParent);
        EXPECT_FALSE(scope) << traceParent;
        auto forcedScope = TryCreateMessageTraceContext("ProcessMessage", traceParent, EMessageTraceSampling::Force);
        EXPECT_FALSE(forcedScope) << traceParent;
    }
}

TEST(TMessageTraceContextTest, ReadsSampledBitFromFutureVersion)
{
    auto scope = TryCreateMessageTraceContext(
        "ProcessMessage",
        "01-0123456789abcdef0123456789abcdef-0123456789abcdef-03-extra");
    ASSERT_TRUE(scope);
    TTraceContextGuard scopeGuard(scope);
    EXPECT_TRUE(TryGetCurrentTraceContext()->IsSampled());
    EXPECT_FALSE(TryGetCurrentTraceContext()->IsDebug());
}

class TRecordingMessageTracer
    : public ITracer
{
public:
    std::vector<TTraceContextPtr> Spans;

    explicit TRecordingMessageTracer(TTraceId traceId)
        : TraceId_(traceId)
    { }

    void Enqueue(TTraceContextPtr trace) override
    {
        if (trace->GetTraceId() == TraceId_) {
            EXPECT_EQ(TryGetCurrentTraceContext(), trace.Get());
            Spans.push_back(std::move(trace));
        }
    }

    void Stop() override
    { }

private:
    const TTraceId TraceId_;
};

TEST(TMessageTraceContextTest, EnqueuesFinishedMessageSpan)
{
    ASSERT_FALSE(GetGlobalTracer());
    TSpanContext parent;
    ASSERT_TRUE(TryParseTraceParent(SampledParent, parent));
    auto exporter = New<TRecordingMessageTracer>(parent.TraceId);
    SetGlobalTracer(exporter);
    auto resetExporter = Finally([] {
        SetGlobalTracer(nullptr);
    });

    auto ambient = TTraceContext::NewRoot("Ambient");
    TCurrentTraceContextGuard ambientGuard(ambient);
    {
        auto guard = TryCreateMessageTraceContextGuard("ProcessMessage", UnsampledParent);
        EXPECT_FALSE(guard);
    }
    {
        auto guard = TryCreateMessageTraceContextGuard("ProcessMessage", SampledParent);
        ASSERT_TRUE(guard);
        ASSERT_TRUE(TryGetCurrentTraceContext());
        EXPECT_FALSE(TryGetCurrentTraceContext()->IsFinished());
        EXPECT_TRUE(exporter->Spans.empty());
    }

    EXPECT_EQ(TryGetCurrentTraceContext(), ambient.Get());
    EXPECT_FALSE(ambient->IsFinished());
    ASSERT_EQ(exporter->Spans.size(), 1u);
    const auto& span = exporter->Spans.front();
    EXPECT_TRUE(span->IsFinished());
    EXPECT_EQ(span->GetSpanName(), "ProcessMessage");
    EXPECT_EQ(span->GetParentSpanId(), parent.SpanId);
}

TEST(TMessageTraceContextTest, AccountsCpuTimeInCurrentEpoch)
{
    ASSERT_FALSE(GetGlobalTracer());
    TSpanContext remoteParent;
    ASSERT_TRUE(TryParseTraceParent(SampledParent, remoteParent));
    auto job = TTraceContext::NewRoot("Job");
    TCurrentTraceContextGuard jobGuard(job);

    for (const auto& [traceParent, sampling] : {
            std::pair(SampledParent, EMessageTraceSampling::RespectParent),
            std::pair(TStringBuf{}, EMessageTraceSampling::Force),
         }) {
        SCOPED_TRACE(traceParent);
        auto epoch = job->CreateChild("Epoch");
        epoch->SetRequestId(TRequestId::Create());
        epoch->SetTargetEndpoint(std::string("epoch"));
        epoch->SetBaggage(NYson::TYsonString(TStringBuf("{epoch=42}")));
        TCurrentTraceContextGuard epochGuard(epoch);
        ASSERT_FALSE(epoch->IsSampled());

        TIntrusivePtr<TRecordingMessageTracer> exporter;
        auto resetExporter = Finally([] {
            SetGlobalTracer(nullptr);
        });
        {
            auto scope = TryCreateMessageTraceContext("ProcessMessage", traceParent, sampling);
            ASSERT_TRUE(scope);
            TTraceContextGuard scopeGuard(scope);
            auto* span = TryGetCurrentTraceContext();
            ASSERT_TRUE(span);
            ASSERT_NE(span, epoch.Get());
            EXPECT_EQ(span->GetRequestId(), TRequestId{});
            EXPECT_FALSE(span->GetTargetEndpoint());
            EXPECT_FALSE(span->GetBaggage());

            const auto epochTime = epoch->GetElapsedCpuTime();
            const auto jobTime = job->GetElapsedCpuTime();
            constexpr NProfiling::TCpuDuration Delta = 100;
            span->IncrementElapsedCpuTime(Delta);
            EXPECT_EQ(epoch->GetElapsedCpuTime(), epochTime + Delta);
            EXPECT_EQ(job->GetElapsedCpuTime(), jobTime + Delta);

            exporter = New<TRecordingMessageTracer>(span->GetTraceId());
            SetGlobalTracer(exporter);
        }

        EXPECT_EQ(TryGetCurrentTraceContext(), epoch.Get());
        EXPECT_FALSE(epoch->IsSampled());
        EXPECT_FALSE(epoch->IsFinished());
        ASSERT_EQ(exporter->Spans.size(), 1u);
        const auto& span = exporter->Spans.front();
        EXPECT_TRUE(span->IsFinished());
        EXPECT_TRUE(span->IsSampled());
        if (traceParent.empty()) {
            EXPECT_NE(span->GetTraceId(), epoch->GetTraceId());
            EXPECT_EQ(span->GetParentSpanId(), InvalidSpanId);
        } else {
            EXPECT_EQ(span->GetTraceId(), remoteParent.TraceId);
            EXPECT_EQ(span->GetParentSpanId(), remoteParent.SpanId);
        }
    }
}

TEST(TMessageTraceContextTest, FinishesAndRestoresContextsOnException)
{
    auto job = TTraceContext::NewRoot("Job");
    job->AddProfilingTag("computation", std::string("test"));
    job->SetAllocationTag("job_id", std::string("test"));
    job->AddLoggingTag("JobPropagatingTag", "test-computation/1");
    TCurrentTraceContextGuard jobGuard(job);
    auto epoch = job->CreateChild("Epoch");
    epoch->AddLoggingTag("EpochId", 42);
    epoch->AddProfilingTag("phase", std::string("epoch"));
    epoch->SetAllocationTag("phase", std::string("epoch"));
    TCurrentTraceContextGuard epochGuard(epoch);

    TTraceContextPtr messageSpan;
    TTraceContextPtr childSpan;
    EXPECT_THROW_WITH_SUBSTRING(
        ([&] {
            auto guard = TryCreateMessageTraceContextGuard("ProcessMessage", SampledParent);
            ASSERT_TRUE(guard);
            messageSpan = TryGetCurrentTraceContext();
            ASSERT_TRUE(messageSpan);
            EXPECT_EQ(messageSpan->GetProfilingTags(), epoch->GetProfilingTags());
            EXPECT_EQ(messageSpan->GetAllocationTagList(), epoch->GetAllocationTagList());
            EXPECT_EQ(messageSpan->GetLoggingTags().GetPayload(), epoch->GetLoggingTags().GetPayload());
            {
                auto child = messageSpan->CreateChild("Child");
                TTraceContextGuard childGuard(child);
                childSpan = TryGetCurrentTraceContext();
                ASSERT_TRUE(childSpan);
                EXPECT_EQ(childSpan->GetParentSpanId(), messageSpan->GetSpanId());
                EXPECT_EQ(childSpan->GetLoggingTags().GetPayload(), epoch->GetLoggingTags().GetPayload());
                EXPECT_FALSE(childSpan->IsFinished());
            }
            EXPECT_TRUE(childSpan->IsFinished());
            EXPECT_EQ(TryGetCurrentTraceContext(), messageSpan.Get());
            THROW_ERROR_EXCEPTION("Failed to process message");
        }()),
        "Failed to process message");

    ASSERT_TRUE(messageSpan);
    EXPECT_TRUE(messageSpan->IsFinished());
    EXPECT_EQ(TryGetCurrentTraceContext(), epoch.Get());
    EXPECT_FALSE(epoch->IsFinished());
}

////////////////////////////////////////////////////////////////////////////////

} // namespace
} // namespace NYT::NFlow::NTesting
