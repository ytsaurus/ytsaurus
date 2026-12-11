#pragma once

#include "private.h"

#include <library/cpp/yt/memory/non_null_ptr.h>

namespace NYT::NTrigrep::NMatcher {

////////////////////////////////////////////////////////////////////////////////

constexpr int MaxExpansionDepth = 64;

bool ExceedsMaxExpansionDepth(TNonNullPtr<re2::Regexp> root);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NTrigrep::NMatcher
