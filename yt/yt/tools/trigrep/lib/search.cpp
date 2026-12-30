#include "search.h"

#include <yt/yt/core/misc/error.h>

namespace NYT::NTrigrep {

////////////////////////////////////////////////////////////////////////////////

namespace {

constexpr int MaxContextLineCount = 1000;

} // namespace

void ValidateContextLineCounts(const TSearchOptions& options)
{
    for (auto [name, lineCount] : {
        std::pair{"before", options.BeforeContextLineCount},
        std::pair{"after", options.AfterContextLineCount},
    }) {
        if (lineCount < 0 || lineCount > MaxContextLineCount) {
            THROW_ERROR_EXCEPTION("Parameter %Qv must be in range [0, %v]",
                name,
                MaxContextLineCount);
        }
    }
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NTrigrep
