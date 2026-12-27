#pragma once

#include <library/cpp/yt/error/error_code.h>

#include <library/cpp/yt/memory/ref_counted.h>

namespace NYT::NTrigrep::NSearch {

////////////////////////////////////////////////////////////////////////////////

DECLARE_REFCOUNTED_STRUCT(TSearchQuery)

YT_DEFINE_ERROR_ENUM(
    ((ReadCallbackFailed) (41102))
);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NTrigrep::NSearch
