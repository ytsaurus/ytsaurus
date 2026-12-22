#pragma once

#include <library/cpp/yt/memory/ref_counted.h>

#include <util/system/types.h>

namespace NYT::NTrigrep::NIndex {

////////////////////////////////////////////////////////////////////////////////

using TTrigram = ui32;
using TPosting = ui32;
using TLineFingerprint = ui8;

DECLARE_REFCOUNTED_CLASS(TSegmentAdviser)

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NTrigrep::NIndex
