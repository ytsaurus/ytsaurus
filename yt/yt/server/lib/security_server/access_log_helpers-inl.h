#ifndef ACCESS_LOG_HELPERS_INL_H_
#error "Direct inclusion of this file is not allowed, include access_log_helpers.h"
// For the sake of sane code completion.
#include "access_log_helpers.h"
#endif

#include <yt/yt/core/ypath/stack.h>

#include <util/generic/hash_set.h>

#include <iterator>
#include <string>
#include <utility>
#include <vector>

namespace NYT::NSecurityServer {

////////////////////////////////////////////////////////////////////////////////

template <class TGetChildren, class TVisitNode>
void VisitSubtreeWithRelativePaths(
    NObjectClient::TObjectId rootNodeId,
    const TGetChildren& getChildren,
    const TVisitNode& visitNode)
{
    struct TStackEntry
    {
        NObjectClient::TObjectId NodeId;
        std::string ChildKey;
        int Depth = 0;
    };

    NYPath::TYPathStack path;
    std::vector<TStackEntry> stack{{.NodeId = rootNodeId}};
    THashSet<NObjectClient::TObjectId> visitedNodeIds;
    while (!stack.empty()) {
        auto entry = std::move(stack.back());
        stack.pop_back();

        if (!visitedNodeIds.insert(entry.NodeId).second) {
            continue;
        }

        if (entry.Depth > 0) {
            while (std::ssize(path.Items()) >= entry.Depth) {
                path.Pop();
            }
            path.Push(entry.ChildKey);
            visitNode(entry.NodeId, path.GetPath());
        }

        for (auto& [key, childId] : getChildren(entry.NodeId)) {
            stack.push_back({
                .NodeId = childId,
                .ChildKey = std::move(key),
                .Depth = entry.Depth + 1,
            });
        }
    }
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NSecurityServer
