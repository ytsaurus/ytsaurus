#include "availability_group.h"

#include <library/cpp/yt/string/format.h>

namespace NYT::NFlow {

////////////////////////////////////////////////////////////////////////////////

TSuppressedAvailabilityGroupsBySource MigrateLegacySuppressedAvailabilityGroups(
    const THashSet<std::string>& legacySuppressedAvailabilityGroups,
    const std::vector<TAvailabilityGroupOrigin>& currentOrigins)
{
    THashMap<std::string, TAvailabilityGroupOrigin> originsByKey;
    THashSet<std::string> ambiguousKeys;

    for (const auto& origin : currentOrigins) {
        auto [it, inserted] = originsByKey.emplace(Format("%v-%v", origin.StreamId, origin.Group), origin);
        if (!inserted && it->second != origin) {
            ambiguousKeys.insert(it->first);
        }
    }

    for (const auto& key : ambiguousKeys) {
        originsByKey.erase(key);
    }

    THashMap<TStreamId, THashSet<std::string>> groupsByStream;
    for (const auto& availabilityGroup : legacySuppressedAvailabilityGroups) {
        if (const auto* origin = originsByKey.FindPtr(availabilityGroup)) {
            groupsByStream[origin->StreamId].insert(origin->Group);
        }
    }
    return groupsByStream;
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow
