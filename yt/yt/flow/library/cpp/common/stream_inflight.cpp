#include "stream_inflight.h"

#include <algorithm>

namespace NYT::NFlow {

////////////////////////////////////////////////////////////////////////////////

namespace {

std::optional<TSystemTimestamp> MinTimestamp(
    std::optional<TSystemTimestamp> lhs,
    std::optional<TSystemTimestamp> rhs)
{
    if (!lhs || !rhs) {
        return lhs ? lhs : rhs;
    }
    return std::min(*lhs, *rhs);
}

} // namespace

////////////////////////////////////////////////////////////////////////////////

bool TStreamInflightBounds::operator==(const TStreamInflightBounds& other) const
{
    return Empty == other.Empty && Suspended == other.Suspended &&
        MinEventTimestamp == other.MinEventTimestamp && MinSystemTimestamp == other.MinSystemTimestamp;
}

void TStreamInflightBounds::Register(TRegistrar registrar)
{
    registrar.Parameter("suspended", &TThis::Suspended)
        .Default(false);
    registrar.Parameter("empty", &TThis::Empty)
        .Default(false);
    registrar.Parameter("min_system_timestamp", &TThis::MinSystemTimestamp)
        .Default();
    registrar.Parameter("min_event_timestamp", &TThis::MinEventTimestamp)
        .Default();
}

void TInflightPoint::Register(TRegistrar registrar)
{
    registrar.Parameter("epoch", &TThis::Epoch);
    registrar.Parameter("commit_timestamp", &TThis::CommitTimestamp);
    registrar.Parameter("bounds", &TThis::Bounds);
    registrar.Parameter("idle_timestamp", &TThis::IdleTimestamp)
        .Default();
    registrar.Parameter("unavailable_timestamp", &TThis::UnavailableTimestamp)
        .Default();
}

void MergeInflightBounds(TStreamInflightBounds* bounds, const TStreamInflightBounds& other)
{
    bounds->Empty &= other.Empty;
    bounds->Suspended &= other.Suspended;
    bounds->MinSystemTimestamp = MinTimestamp(bounds->MinSystemTimestamp, other.MinSystemTimestamp);
    bounds->MinEventTimestamp = MinTimestamp(bounds->MinEventTimestamp, other.MinEventTimestamp);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow
