#pragma once

#include "public.h"

#include <util/generic/hash_set.h>

namespace NYT::NFlow {

////////////////////////////////////////////////////////////////////////////////

struct TAvailabilityGroupOrigin
{
    TStreamId StreamId;
    std::string Group;

    bool operator==(const TAvailabilityGroupOrigin&) const = default;
};

using TUnavailableGroupsBySourceMap = THashMap<TStreamId, THashMap<std::string, TSystemTimestamp>>;
using TSuppressedAvailabilityGroupsBySource = THashMap<TStreamId, THashSet<std::string>>;

TSuppressedAvailabilityGroupsBySource MigrateLegacySuppressedAvailabilityGroups(
    const THashSet<std::string>& legacySuppressedAvailabilityGroups,
    const std::vector<TAvailabilityGroupOrigin>& currentOrigins);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow
