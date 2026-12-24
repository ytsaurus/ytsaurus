#pragma once

#include "public.h"

#include <yt/yt/core/ypath/public.h>

namespace NYT::NOrm::NAttributes {

////////////////////////////////////////////////////////////////////////////////

bool IsAttributePath(TStringBuf path);

bool IsSingleSegmentAttributePath(NYPath::TYPathBuf path);

void ValidateAttributePath(NYPath::TYPathBuf path);

//! One of them is an ancestor of the another.
//! The attribute paths are supposed to be valid.
bool AreAttributesRelated(NYPath::TYPathBuf lhs, NYPath::TYPathBuf rhs);

//! |pattern| may contain asterisks.
//! |path| must be free of asterisks.
EAttributePathMatchResult MatchAttributePathToPattern(NYPath::TYPathBuf pattern, NYPath::TYPathBuf path);

using TSplitResult = std::pair<std::optional<NYPath::TYPath>, NYPath::TYPath>;
// If the path is a full prefix of the pattern (up to the list-index indicators on asterisk places)
// returns the prefix(from pattern) and remaining pattern suffix.
TSplitResult TryConsumePrefix(NYPath::TYPathBuf pattern, NYPath::TYPathBuf path);
// Return first literal from the path (with starting slash) if any.
TSplitResult GetAttributePathRoot(NYPath::TYPathBuf path, int rootLength = 1);

//! Leaves the tokenizer on the list index so the caller can continue along the path.
TIndexParseResult ParseListIndexFromPath(NYPath::TTokenizer* tokenizer, int count);

bool PathContainsAsterisk(NYPath::TYPathBuf path);

std::optional<std::pair<NYPath::TYPathBuf, NYPath::TYPathBuf>> TrySplitPatternByAsterisk(
    NYPath::TYPathBuf path Y_LIFETIME_BOUND);

// Split pattern by asterisk. Always return first part, optional part is set if there is asterisk.
std::pair<NYPath::TYPath, std::optional<NYPath::TYPath>> SplitPatternByAsterisk(NYPath::TYPathBuf path);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NOrm::NAttributes
