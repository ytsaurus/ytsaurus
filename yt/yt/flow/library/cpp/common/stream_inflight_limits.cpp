#include "stream_inflight_limits.h"

#include <algorithm>

namespace NYT::NFlow {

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
    registrar.ExternalClassParameter("reserved_bytes", &TThat::ReservedBytes)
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
    registrar.Parameter("reserved_bytes", &TThis::ReservedBytes)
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

namespace {

void PublishPeak(std::atomic<i64>* peak, i64 sample, i64 maxSeen)
{
    // Even an unchanged maximum needs a successful RMW: a concurrent reset must
    // force publication of this update's resident value before its counters.
    while (!peak->compare_exchange_weak(
        maxSeen,
        std::max(maxSeen, sample),
        std::memory_order::relaxed))
    {
    }
}

} // namespace

////////////////////////////////////////////////////////////////////////////////

TStreamLimitUsageState::TStreamLimitUsageState(i64 inflationPerMessage)
    : InflationPerMessage_(inflationPerMessage)
{ }

void TStreamLimitUsageState::Update(const TStreamUsage& usage, i64 acceptedTransferBytes)
{
    BeginUpdate();
    if (acceptedTransferBytes > 0) {
        PublishPeak(&MaxAcceptedTransferBytes_, acceptedTransferBytes, MaxAcceptedTransferBytes_.load(std::memory_order::relaxed));
    }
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
    PublishPeak(&MaxInflatedInflightBytes_, inflatedInflightBytes, maxSeen);
}

void TStreamLimitUsageState::FinishUpdate(const TStreamUsage& usage)
{
    PendingInflatedBytes_.store(static_cast<ui64>(usage.PendingInflatedBytes), std::memory_order_relaxed);
    CumulativeByteIn_.store(static_cast<ui64>(usage.CumulativeByteIn), std::memory_order_relaxed);
    CumulativeByteOut_.store(static_cast<ui64>(usage.CumulativeByteOut), std::memory_order_relaxed);
    CumulativeCountIn_.store(static_cast<ui64>(usage.CumulativeCountIn), std::memory_order_relaxed);
    CumulativeCountOut_.store(static_cast<ui64>(usage.CumulativeCountOut), std::memory_order_relaxed);
    ReservedBytes_.store(usage.ReservedBytes, std::memory_order_relaxed);
    UpdateVersion_.fetch_add(1, std::memory_order::release);
}

// Reservations can go down as resident bytes go up, so the cumulative counters
// alone cannot detect a torn snapshot. Read both under the same writer version.
TStreamUsage TStreamLimitUsageState::Read() const
{
    while (true) {
        auto version = UpdateVersion_.load(std::memory_order::acquire);
        if (version % 2 != 0) {
            continue;
        }
        TStreamUsage usage{
            .CumulativeByteIn = static_cast<i64>(CumulativeByteIn_.load(std::memory_order_relaxed)),
            .CumulativeByteOut = static_cast<i64>(CumulativeByteOut_.load(std::memory_order_relaxed)),
            .CumulativeCountIn = static_cast<i64>(CumulativeCountIn_.load(std::memory_order_relaxed)),
            .CumulativeCountOut = static_cast<i64>(CumulativeCountOut_.load(std::memory_order_relaxed)),
            .PendingInflatedBytes = static_cast<i64>(PendingInflatedBytes_.load(std::memory_order_relaxed)),
            .ReservedBytes = ReservedBytes_.load(std::memory_order_relaxed),
        };
        std::atomic_thread_fence(std::memory_order::acquire);
        if (version == UpdateVersion_.load(std::memory_order::relaxed)) {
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
    observation->MaxAcceptedTransferBytes = std::max(
        observation->MaxAcceptedTransferBytes,
        MaxAcceptedTransferBytes_.exchange(0, std::memory_order::relaxed));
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
    auto guard = Guard(Transfer.Lock);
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
