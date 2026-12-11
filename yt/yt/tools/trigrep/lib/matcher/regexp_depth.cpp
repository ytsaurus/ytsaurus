#include "regexp_depth.h"

#include <contrib/libs/re2/re2/regexp.h>

#include <utility>
#include <vector>

namespace NYT::NTrigrep::NMatcher {

////////////////////////////////////////////////////////////////////////////////

bool ExceedsMaxExpansionDepth(TNonNullPtr<re2::Regexp> root)
{
    std::vector<std::pair<re2::Regexp*, int>> stack{{&*root, 0}};
    while (!stack.empty()) {
        auto [regexp, depth] = stack.back();
        stack.pop_back();
        if (depth > MaxExpansionDepth) {
            return true;
        }
        for (int index = 0; index < regexp->nsub(); ++index) {
            stack.emplace_back(regexp->sub()[index], depth + 1);
        }
    }
    return false;
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NTrigrep::NMatcher
