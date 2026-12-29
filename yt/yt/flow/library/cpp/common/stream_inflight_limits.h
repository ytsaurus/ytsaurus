#pragma once

#include "public.h"

#include <yt/yt/flow/library/cpp/buffers/offered_rate_estimator.h>

#include <yt/yt/core/ytree/yson_struct.h>

#include <library/cpp/yt/memory/ref_counted.h>

#include <library/cpp/yt/system/spin_lock.h>

#include <util/datetime/base.h>

#include <util/generic/hash.h>
#include <util/system/types.h>

#include <atomic>
#include <limits>
#include <optional>

namespace NYT::NFlow {

////////////////////////////////////////////////////////////////////////////////

struct TStreamUsage
{
    i64 CumulativeByteIn = 0;
    i64 CumulativeByteOut = 0;
    i64 CumulativeCountIn = 0;
    i64 CumulativeCountOut = 0;
    //! Announced-but-not-admitted backlog, inflated bytes. Not used for
    //! back-pressure (that compares in-flight against the limit), but the v2
    //! buffer manager reads it to bootstrap the drain cap and grow headroom.
    i64 PendingInflatedBytes = 0;
    //! Transfer memory still owned by incoming RPCs, including unused grants.
    i64 ReservedBytes = 0;

    //! In-flight bytes inflated by the per-message technical cost — the quantity
    //! back-pressure compares against the limit.
    i64 GetInflatedInflightBytes(i64 inflationPerMessage) const
    {
        return (CumulativeByteIn - CumulativeByteOut) + (CumulativeCountIn - CumulativeCountOut) * inflationPerMessage;
    }
};

struct TStreamUsageObservation
{
    TStreamUsage Usage;
    i64 MaxInflatedInflightBytes = 0;
    ui64 UpdateVersion = 0;
    i64 MaxAcceptedTransferBytes = 0;
};

struct TStreamUsageSerializer
    : public virtual NYTree::TExternalizedYsonStruct
{
    REGISTER_EXTERNALIZED_YSON_STRUCT(TStreamUsage, TStreamUsageSerializer);

    static void Register(TRegistrar registrar);
};

ASSIGN_EXTERNAL_YSON_SERIALIZER(TStreamUsage, TStreamUsageSerializer);

////////////////////////////////////////////////////////////////////////////////

//! Input buffer state at its last stream limit recalculation, in inflated bytes
//! unless stated otherwise.
struct TInputBufferDiagnostics
    : public NYTree::TYsonStructLite
{
    //! Wall-clock time of the recalculation.
    TInstant RecalculationInstant;
    i64 LimitBytes{};
    i64 UsedInflatedBytes{};
    i64 ReservedBytes{};
    //! Raw bytes.
    i64 ReadyBytes{};
    //! Raw bytes.
    i64 NotPersistedBytes{};
    //! Room granted to the offers: max(0.9 * limit - used, 0), but at least 1 for an
    //! empty buffer with a positive limit, so the first bucket of a fresh offer is
    //! granted.
    i64 InflatedFreeBytes{};
    i64 OfferingConnectionCount{};
    //! Includes the announced backlog.
    TOfferedRateEstimate OfferedRateEstimate;

    REGISTER_YSON_STRUCT_LITE(TInputBufferDiagnostics);

    static void Register(TRegistrar registrar);
};

////////////////////////////////////////////////////////////////////////////////

//! A single pending oversized head. Only the buffer manager may assign an
//! exception and only the input invoker may convert it to an in-use grant.
struct TInputTransferState
{
    YT_DECLARE_SPIN_LOCK(TSpinLock, Lock);
    bool Managed = false;
    bool Closed = false;
    TGuid ConnectionId;
    i64 HeadId = 0;
    i64 HeadBytes = 0;
    TInstant WaitingSince;
    TInstant ValidUntil;
    TDuration PollPeriod;
    TInstant AssignedUntil;
    bool InUse = false;
};

////////////////////////////////////////////////////////////////////////////////

//! Per-stream usage + limit slot: several independent atomic channels shared
//! between the owning buffer/store and the buffer manager. Channel ownership:
//!   - usage snapshot + peak watermark: written by the owning buffer/store
//!     (#Update), read by the manager tick; the peak is a destructive read
//!     with a SINGLE-consumer contract — only the manage tick may call
//!     #ReadAndResetUsageObservation() or #ReadAndResetMaxInflatedInflightBytes().
//!   - limit: written by the manager, read by the owner's admission checks.
//!   - offered rate: written by the input buffer (or the source computation),
//!     read by the manager tick.
//!   - estimated speed: written by the manager, read by the warmup poller.
//!   - demand: written by the manager, read by job status reporting.
//!   - diagnostics: enabled by the manager; the input buffer publishes its
//!     snapshot only while enabled, the manager tick reads it.
class alignas(64) TStreamLimitUsageState
    : public TRefCounted
{
public:
    TInputTransferState Transfer;

    explicit TStreamLimitUsageState(i64 inflationPerMessage = 0);

    void Update(const TStreamUsage& usage, i64 acceptedTransferBytes = 0);

    //! Republishes unchanged resident usage if the manager has consumed its peak.
    void RepublishIfPeakReset(const TStreamUsage& usage);
    TStreamUsage Read() const;

    //! Coherent usage and maximum inflated in-flight bytes published by #Update()
    //! since the last reset. Starting occupancy is excluded unless republished.
    TStreamUsageObservation ReadAndResetUsageObservation();

    //! Returns whether no #Update() has started since the manager's observation.
    bool IsUsageObservationCurrent(ui64 updateVersion);

    //! Maximum inflated in-flight bytes seen by #Update since the previous call;
    //! captures usage peaks between periodic manager reads.
    i64 ReadAndResetMaxInflatedInflightBytes();

    //! Estimated stream speed, inflated bytes per second; published by the buffer
    //! manager, consumed for warm-start persistence.
    void SetEstimatedInflatedSpeed(double inflatedBytesPerSecond);
    double GetEstimatedInflatedSpeed() const;

    //! Producer rate offered to this stream, in INFLATED bytes per second: an
    //! instant, limit-independent demand signal. Published either by the input
    //! buffer from the announced backlog (Σ inflated bytes over the backlog's
    //! time span) or, for a source computation's outputs, from the source's own
    //! raw estimate — #SetOfferedRawRate converts it using this stream's
    //! per-message inflation. Zero when the backlog is too fresh or absent to
    //! estimate. Recomputed only when offers arrive, so it can go stale after
    //! the producers vanish; harmless since an empty backlog drops the issued
    //! limit to zero anyway.
    void SetOfferedInflatedBytesPerSecond(double rate);
    void SetOfferedRawRate(double bytesPerSecond, double messagesPerSecond);
    double GetOfferedInflatedBytesPerSecond() const;

    void SetLimitBytes(i64 limitBytes);
    i64 GetLimitBytes() const;

    //! Pre-pool v2 demand in inflated bytes, excluding overrides and speculative output.
    void SetDemandBytes(std::optional<i64> demandBytes);
    std::optional<i64> GetDemandBytes() const;

    i64 GetInflationPerMessage() const;
    bool IsUsageWithinLimits(const TStreamUsage& usage) const;

    //! Disabling drops the published input buffer diagnostics.
    void SetDiagnosticsEnabled(bool enabled);
    bool AreDiagnosticsEnabled() const;
    void PublishInputBufferDiagnostics(TInputBufferDiagnostics&& diagnostics);
    std::optional<TInputBufferDiagnostics> ReadInputBufferDiagnostics() const;

private:
    std::atomic<ui64> UpdateVersion_{0};
    std::atomic<ui64> CumulativeByteIn_{0};
    std::atomic<ui64> CumulativeByteOut_{0};
    std::atomic<ui64> CumulativeCountIn_{0};
    std::atomic<ui64> CumulativeCountOut_{0};
    std::atomic<ui64> PendingInflatedBytes_{0};
    std::atomic<i64> ReservedBytes_{0};
    std::atomic<i64> MaxAcceptedTransferBytes_{0};
    std::atomic<i64> LimitBytes_{std::numeric_limits<i64>::max()};
    std::atomic<i64> DemandBytes_{-1};
    std::atomic<i64> MaxInflatedInflightBytes_{0};
    std::atomic<double> EstimatedInflatedSpeed_{0};
    std::atomic<double> OfferedInflatedBytesPerSecond_{0};
    const i64 InflationPerMessage_;

    std::atomic<bool> DiagnosticsEnabled_ = false;
    YT_DECLARE_SPIN_LOCK(TSpinLock, DiagnosticsLock_);
    std::optional<TInputBufferDiagnostics> InputBufferDiagnostics_;

    friend class TStreamLimitUsageStateTestAccessor;

    void BeginUpdate();
    void PublishInflightPeak(i64 inflatedInflightBytes, i64 maxSeen);
    void FinishUpdate(const TStreamUsage& usage);
    std::optional<ui64> BeginUsageObservation(TStreamUsageObservation* observation) const;
    bool FinishUsageObservation(TStreamUsageObservation* observation, ui64 version);
};

DEFINE_REFCOUNTED_TYPE(TStreamLimitUsageState);

////////////////////////////////////////////////////////////////////////////////

using TStreamLimitUsageStateMap = THashMap<TStreamId, TStreamLimitUsageStatePtr>;

////////////////////////////////////////////////////////////////////////////////

//! Returns the subset of |states| whose current cumulative usage is still
//! within the back-pressure limit.
THashSet<TStreamId> GetStreamsWithinLimits(const TStreamLimitUsageStateMap& states);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow
