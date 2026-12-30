#pragma once

#include "zstd_search.h"

#include <yt/yt/tools/trigrep/lib/index/frame_selector.h>

#include <optional>

namespace NYT::NTrigrep::NSearch {

////////////////////////////////////////////////////////////////////////////////

// Returns the offset for tail decoding, if needed.
std::optional<i64> SearchIndexedZstdRange(
    const std::vector<NIndex::TIndexedFrame>& frames,
    TNonNullPtr<NMatcher::TMatchWriter> writer,
    const TZstdSearchOptions& options,
    TNonNullPtr<TError> firstFallbackError);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NTrigrep::NSearch
