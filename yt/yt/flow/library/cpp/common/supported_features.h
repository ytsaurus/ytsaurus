#pragma once

#include <library/cpp/yt/misc/enum.h>

namespace NYT::NFlow {

////////////////////////////////////////////////////////////////////////////////

//! Features supported by this controller build, advertised by get-supported-features.
DEFINE_ENUM(EControllerFeature,
    // Base/effective DynamicSpec views, blame, and versioned patches with cancellation and reset.
    (DynamicSpecPatches)
    // `allow_spec_update_without_stop` in set-pipeline-specs.
    (SpecUpdateWithoutStop)
);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow
