#include "internal_urls.h"

namespace NYT::NFlow::NInternalUrls {

////////////////////////////////////////////////////////////////////////////////

std::optional<std::string> CommitUrl(std::string_view commitHash)
{
    if (commitHash.empty() || VcsCommitUrlPrefix.empty()) {
        return std::nullopt;
    }
    return std::string(VcsCommitUrlPrefix).append(commitHash);
}

std::optional<std::string> RevisionUrl(std::optional<int> revision)
{
    if (!revision || *revision <= 0 || VcsRevisionUrlPrefix.empty()) {
        return std::nullopt;
    }
    return std::string(VcsRevisionUrlPrefix) + std::to_string(*revision);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow::NInternalUrls
