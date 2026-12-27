#include "message_trace_context.h"

#include <algorithm>

namespace NYT::NFlow {

using namespace NTracing;

////////////////////////////////////////////////////////////////////////////////

namespace {

// Reject legacy formats accepted by the core parser.
bool TryParseW3CTraceParent(TStringBuf w3cTraceParent, TSpanContext* parent)
{
    constexpr size_t PrefixLength = 55;

    // Future versions can extend the version 00 format after a dash.
    if (w3cTraceParent.size() < PrefixLength ||
        (w3cTraceParent.size() > PrefixLength &&
            (w3cTraceParent.StartsWith("00") || w3cTraceParent[PrefixLength] != '-')))
    {
        return false;
    }

    const auto prefix = w3cTraceParent.substr(0, PrefixLength);
    auto isLowerHexOrDash = [] (char ch) {
        return ch == '-' || ('0' <= ch && ch <= '9') || ('a' <= ch && ch <= 'f');
    };
    return std::ranges::count(prefix, '-') == 3 &&
        std::ranges::all_of(prefix, isLowerHexOrDash) &&
        TryParseTraceParent(prefix, *parent);
}

} // namespace

TTraceContextPtr TryCreateMessageTraceContext(
    TStringBuf name,
    TStringBuf w3cTraceParent,
    EMessageTraceSampling sampling)
{
    const bool force = sampling == EMessageTraceSampling::Force;
    TSpanContext wireParent;
    if (w3cTraceParent.empty()) {
        if (!force) {
            return nullptr;
        }
        wireParent.TraceId = TTraceId::Create();
    } else if (!TryParseW3CTraceParent(w3cTraceParent, &wireParent) || !(wireParent.Sampled || force)) {
        return nullptr;
    }

    // W3C flags do not carry the YT debug flag.
    wireParent.Debug = false;
    auto* localParent = TryGetCurrentTraceContext();
    auto span = New<TTraceContext>(wireParent, std::string{name}, localParent);

    // The local parent supplies CPU accounting and logging tags. Sampling follows the message.
    span->SetSampled();
    if (localParent) {
        span->SetProfilingTags(localParent->GetProfilingTags());
        span->SetAllocationTagList(localParent->GetAllocationTagList());
        span->SetRequestId({});
        span->SetTargetEndpoint(std::nullopt);
        span->SetBaggage({});
    }

    return span;
}

std::optional<TTraceContextGuard> TryCreateMessageTraceContextGuard(
    TStringBuf name,
    TStringBuf w3cTraceParent,
    EMessageTraceSampling sampling)
{
    auto span = TryCreateMessageTraceContext(name, w3cTraceParent, sampling);
    if (!span) {
        return std::nullopt;
    }
    return std::optional<TTraceContextGuard>(std::in_place, std::move(span));
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow
