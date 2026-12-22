#include "stream_inflight_limits.h"

#include <algorithm>

namespace NYT::NFlow {

////////////////////////////////////////////////////////////////////////////////

namespace {

ui64 ComputeSeq(const TStreamUsage& usage)
{
    return static_cast<ui64>(usage.CumulativeByteIn) + static_cast<ui64>(usage.CumulativeByteOut) + static_cast<ui64>(usage.CumulativeCountIn) + static_cast<ui64>(usage.CumulativeCountOut);
}

} // namespace

////////////////////////////////////////////////////////////////////////////////

void TStreamUsageSerializer::Register(TRegistrar registrar)
{
    registrar.ExternalClassParameter("cumulative_byte_in", &TThat::CumulativeByteIn)
        .Default();
    registrar.ExternalClassParameter("cumulative_byte_out", &TThat::CumulativeByteOut)
        .Default();
    registrar.ExternalClassParameter("cumulative_count_in", &TThat::CumulativeCountIn)
        .Default();
    registrar.ExternalClassParameter("cumulative_count_out", &TThat::CumulativeCountOut)
        .Default();
    registrar.ExternalClassParameter("pending_inflated_bytes", &TThat::PendingInflatedBytes)
        .Default();
}

////////////////////////////////////////////////////////////////////////////////

void TInputBufferDiagnostics::Register(TRegistrar registrar)
{
    registrar.Parameter("recalculation_instant", &TThis::RecalculationInstant)
        .Default();
    registrar.Parameter("limit_bytes", &TThis::LimitBytes)
        .Default();
    registrar.Parameter("used_inflated_bytes", &TThis::UsedInflatedBytes)
        .Default();
    registrar.Parameter("ready_bytes", &TThis::ReadyBytes)
        .Default();
    registrar.Parameter("not_persisted_bytes", &TThis::NotPersistedBytes)
        .Default();
    registrar.Parameter("inflated_free_bytes", &TThis::InflatedFreeBytes)
        .Default();
    registrar.Parameter("offering_connection_count", &TThis::OfferingConnectionCount)
        .Default();
    registrar.Parameter("offered_rate_estimate", &TThis::OfferedRateEstimate)
        .Default();
}

////////////////////////////////////////////////////////////////////////////////

TStreamLimitUsageState::TStreamLimitUsageState(i64 inflationPerMessage)
    : InflationPerMessage_(inflationPerMessage)
{ }

void TStreamLimitUsageState::Update(const TStreamUsage& usage)
{
    BeginUpdate();
    PublishInflightPeak(
        usage.GetInflatedInflightBytes(InflationPerMessage_),
        MaxInflatedInflightBytes_.load(std::memory_order::relaxed));
    FinishUpdate(usage);
}

void TStreamLimitUsageState::RepublishIfPeakReset(const TStreamUsage& usage)
{
    // A concurrent reset can follow this check. When restoring the peak, advance the
    // version as well so the manager can detect a publication overlapping a limit raise.
    if (MaxInflatedInflightBytes_.load(std::memory_order::relaxed) == 0) {
        Update(usage);
    }
}

void TStreamLimitUsageState::BeginUpdate()
{
    UpdateVersion_.fetch_add(1, std::memory_order::relaxed);
    std::atomic_thread_fence(std::memory_order::release);
}

void TStreamLimitUsageState::PublishInflightPeak(i64 inflatedInflightBytes, i64 maxSeen)
{
    // Even an unchanged maximum needs a successful RMW: a concurrent reset must
    // force publication of this update's resident value before its counters.
    while (!MaxInflatedInflightBytes_.compare_exchange_weak(
        maxSeen,
        std::max(maxSeen, inflatedInflightBytes),
        std::memory_order::relaxed))
    {
    }
}

void TStreamLimitUsageState::FinishUpdate(const TStreamUsage& usage)
{
    PendingInflatedBytes_.store(static_cast<ui64>(usage.PendingInflatedBytes), std::memory_order_relaxed);
    CumulativeByteIn_.store(static_cast<ui64>(usage.CumulativeByteIn), std::memory_order_relaxed);
    CumulativeByteOut_.store(static_cast<ui64>(usage.CumulativeByteOut), std::memory_order_relaxed);
    CumulativeCountIn_.store(static_cast<ui64>(usage.CumulativeCountIn), std::memory_order_relaxed);
    CumulativeCountOut_.store(static_cast<ui64>(usage.CumulativeCountOut), std::memory_order_relaxed);
    Seq_.store(ComputeSeq(usage), std::memory_order_release);
    UpdateVersion_.fetch_add(1, std::memory_order::release);
}

// Sum-as-seq seqlock: the single writer publishes a release store of the
// monotonically-growing sum of the four cumulative counters after the relaxed
// stores of the counters themselves. The reader spins until the sum of its
// snapshot matches the seq it loaded — any torn read strictly increases the
// sum (writers are monotonic), so the equality check rejects it. PendingInflatedBytes
// is diagnostic and rides outside the seq.
TStreamUsage TStreamLimitUsageState::Read() const
{
    while (true) {
        auto seq = Seq_.load(std::memory_order_acquire);
        TStreamUsage usage{
            .CumulativeByteIn = static_cast<i64>(CumulativeByteIn_.load(std::memory_order_relaxed)),
            .CumulativeByteOut = static_cast<i64>(CumulativeByteOut_.load(std::memory_order_relaxed)),
            .CumulativeCountIn = static_cast<i64>(CumulativeCountIn_.load(std::memory_order_relaxed)),
            .CumulativeCountOut = static_cast<i64>(CumulativeCountOut_.load(std::memory_order_relaxed)),
            .PendingInflatedBytes = static_cast<i64>(PendingInflatedBytes_.load(std::memory_order_relaxed)),
        };
        if (ComputeSeq(usage) == seq) {
            return usage;
        }
    }
}

std::optional<ui64> TStreamLimitUsageState::BeginUsageObservation(TStreamUsageObservation* observation) const
{
    auto version = UpdateVersion_.load(std::memory_order::acquire);
    if (version % 2 != 0) {
        return std::nullopt;
    }
    observation->Usage = Read();
    return version;
}

bool TStreamLimitUsageState::FinishUsageObservation(TStreamUsageObservation* observation, ui64 version)
{
    observation->MaxInflatedInflightBytes = std::max(
        observation->MaxInflatedInflightBytes,
        MaxInflatedInflightBytes_.exchange(0, std::memory_order::relaxed));
    std::atomic_thread_fence(std::memory_order::acquire);
    return UpdateVersion_.load(std::memory_order::relaxed) == version;
}

TStreamUsageObservation TStreamLimitUsageState::ReadAndResetUsageObservation()
{
    TStreamUsageObservation observation;
    while (true) {
        auto version = BeginUsageObservation(&observation);
        if (version && FinishUsageObservation(&observation, *version)) {
            observation.UpdateVersion = *version;
            return observation;
        }
        // Keep every consumed peak across retries. Progress requires a gap
        // between updates by the single buffer/store writer.
    }
}

bool TStreamLimitUsageState::IsUsageObservationCurrent(ui64 updateVersion)
{
    // An RMW reads its immediate predecessor in modification order. Release
    // orders the manager's limit store before this check without advancing the version.
    return UpdateVersion_.fetch_add(0, std::memory_order::acq_rel) == updateVersion;
}

i64 TStreamLimitUsageState::ReadAndResetMaxInflatedInflightBytes()
{
    return MaxInflatedInflightBytes_.exchange(0, std::memory_order_relaxed);
}

void TStreamLimitUsageState::SetEstimatedInflatedSpeed(double inflatedBytesPerSecond)
{
    EstimatedInflatedSpeed_.store(inflatedBytesPerSecond, std::memory_order_relaxed);
}

double TStreamLimitUsageState::GetEstimatedInflatedSpeed() const
{
    return EstimatedInflatedSpeed_.load(std::memory_order_relaxed);
}

void TStreamLimitUsageState::SetOfferedInflatedBytesPerSecond(double rate)
{
    OfferedInflatedBytesPerSecond_.store(rate, std::memory_order_relaxed);
}

void TStreamLimitUsageState::SetOfferedRawRate(double bytesPerSecond, double messagesPerSecond)
{
    SetOfferedInflatedBytesPerSecond(bytesPerSecond + messagesPerSecond * InflationPerMessage_);
}

double TStreamLimitUsageState::GetOfferedInflatedBytesPerSecond() const
{
    return OfferedInflatedBytesPerSecond_.load(std::memory_order_relaxed);
}

void TStreamLimitUsageState::SetLimitBytes(i64 limitBytes)
{
    LimitBytes_.store(limitBytes, std::memory_order_relaxed);
}

i64 TStreamLimitUsageState::GetLimitBytes() const
{
    return LimitBytes_.load(std::memory_order_relaxed);
}

void TStreamLimitUsageState::SetDemandBytes(std::optional<i64> demandBytes)
{
    DemandBytes_.store(demandBytes.value_or(-1), std::memory_order_relaxed);
}

std::optional<i64> TStreamLimitUsageState::GetDemandBytes() const
{
    auto demandBytes = DemandBytes_.load(std::memory_order_relaxed);
    return demandBytes >= 0 ? std::optional<i64>(demandBytes) : std::nullopt;
}

i64 TStreamLimitUsageState::GetInflationPerMessage() const
{
    return InflationPerMessage_;
}

bool TStreamLimitUsageState::IsUsageWithinLimits(const TStreamUsage& usage) const
{
    return usage.GetInflatedInflightBytes(InflationPerMessage_) <= GetLimitBytes();
}

void TStreamLimitUsageState::SetDiagnosticsEnabled(bool enabled)
{
    DiagnosticsEnabled_.store(enabled, std::memory_order::relaxed);
    if (!enabled) {
        auto guard = Guard(DiagnosticsLock_);
        InputBufferDiagnostics_.reset();
    }
}

bool TStreamLimitUsageState::AreDiagnosticsEnabled() const
{
    return DiagnosticsEnabled_.load(std::memory_order::relaxed);
}

void TStreamLimitUsageState::PublishInputBufferDiagnostics(TInputBufferDiagnostics&& diagnostics)
{
    auto guard = Guard(DiagnosticsLock_);
    // Rechecked under the lock so that a racing publication cannot outlive a disable.
    if (DiagnosticsEnabled_.load(std::memory_order::relaxed)) {
        InputBufferDiagnostics_ = std::move(diagnostics);
    }
}

std::optional<TInputBufferDiagnostics> TStreamLimitUsageState::ReadInputBufferDiagnostics() const
{
    auto guard = Guard(DiagnosticsLock_);
    return InputBufferDiagnostics_;
}

////////////////////////////////////////////////////////////////////////////////

THashSet<TStreamId> GetStreamsWithinLimits(const TStreamLimitUsageStateMap& states)
{
    THashSet<TStreamId> result;
    for (const auto& [streamId, state] : states) {
        if (state->IsUsageWithinLimits(state->Read())) {
            result.insert(streamId);
        }
    }
    return result;
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow
