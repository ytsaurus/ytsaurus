#pragma once

#include <yt/yt/flow/library/cpp/companion/client/batch_codec.h>
#include <yt/yt/flow/library/cpp/companion/client/companion_proxy.h>

namespace NYT::NFlow::NPythonCompanion {

////////////////////////////////////////////////////////////////////////////////

// Loopback client for the protocol tests and load generator.
TProtobufString InvokeCompanion(
    const NCompanion::TCompanionProxy& proxy,
    const std::string& method,
    const std::string& body,
    TDuration timeout);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow::NPythonCompanion
