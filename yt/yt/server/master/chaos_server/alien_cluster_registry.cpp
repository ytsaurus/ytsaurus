#include "alien_cluster_registry.h"

#include <yt/yt/server/master/cell_master/serialize.h>

#include <yt/yt/core/phoenix/type_def.h>
#include <yt/yt/core/phoenix/yson_def.h>

namespace NYT::NChaosServer {

using namespace NCellMaster;

////////////////////////////////////////////////////////////////////////////////

int TAlienClusterRegistry::GetOrRegisterAlienClusterIndex(const std::string& clusterName)
{
    if (auto it = NameToIndex_.find(clusterName)) {
        return it->second;
    }

    int alienClusterIndex = IndexToName_.size();
    IndexToName_.push_back(clusterName);
    YT_VERIFY(NameToIndex_.emplace(clusterName, alienClusterIndex).second);
    return alienClusterIndex;
}

std::optional<int> TAlienClusterRegistry::FindAlienClusterIndex(const std::string& clusterName) const
{
    if (auto it = NameToIndex_.find(clusterName); it != NameToIndex_.end()) {
        return it->second;
    }
    return std::nullopt;
}

const std::string& TAlienClusterRegistry::GetAlienClusterName(int alienClusterIndex) const
{
    YT_VERIFY(alienClusterIndex < std::ssize(IndexToName_));
    return IndexToName_[alienClusterIndex];
}

void TAlienClusterRegistry::Clear()
{
    NameToIndex_.clear();
    IndexToName_.clear();
}

void TAlienClusterRegistry::RegisterMetadata(auto&& registrar)
{
    registrar.PropertyField(
        /*tag*/ 1,
        "IndexToName_",
        &TThis::GetIndexToName,
        &TThis::SetIndexToName)();
}

const std::vector<std::string>& TAlienClusterRegistry::GetIndexToName() const
{
    return IndexToName_;
}

void TAlienClusterRegistry::SetIndexToName(std::vector<std::string> indexToName)
{
    IndexToName_ = std::move(indexToName);

    for (int alienClusterIndex = 0; alienClusterIndex < std::ssize(IndexToName_); ++alienClusterIndex) {
        YT_VERIFY(NameToIndex_.emplace(IndexToName_[alienClusterIndex], alienClusterIndex).second);
    }
}

PHOENIX_DEFINE_TYPE(TAlienClusterRegistry);
PHOENIX_DEFINE_YSON_DUMPABLE_TYPE_MIXIN(TAlienClusterRegistry);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NChaosServer
