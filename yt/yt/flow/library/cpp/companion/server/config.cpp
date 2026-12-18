#include "config.h"

#include <yt/yt/core/misc/fs.h>

#include <yt/yt/core/ytree/convert.h>

#include <util/system/env.h>

namespace NYT::NFlow::NCompanionServer {

using namespace NYTree;

////////////////////////////////////////////////////////////////////////////////

NCompanion::TCompanionExecutionConfigPtr LoadCompanionExecutionConfigFromEnv()
{
    auto mode = GetEnv("YT_FLOW_MODE");
    THROW_ERROR_EXCEPTION_IF(mode.empty(),
        "YT_FLOW_MODE environment variable is not set; "
        "the companion binary must be spawned by a Flow worker or controller");
    THROW_ERROR_EXCEPTION_UNLESS(mode == "Worker" || mode == "Controller",
        "Invalid YT_FLOW_MODE %Qv; expected Worker or Controller",
        mode);

    auto rawConfig = GetEnv("YT_FLOW_COMPANION_CONFIG");
    THROW_ERROR_EXCEPTION_IF(rawConfig.empty(),
        "YT_FLOW_COMPANION_CONFIG environment variable is not set");

    NCompanion::TCompanionExecutionConfigPtr config;
    try {
        config = ConvertTo<NCompanion::TCompanionExecutionConfigPtr>(
            NYson::TYsonStringBuf(rawConfig));
    } catch (const std::exception& ex) {
        THROW_ERROR_EXCEPTION("Failed to parse YT_FLOW_COMPANION_CONFIG")
            .With(ex);
    }

    if (config->Transport != NCompanion::ECompanionTransport::YTRpc) {
        THROW_ERROR_EXCEPTION("The C++ companion requires transport yt_rpc, got %Qlv",
            config->Transport);
    }
    ValidateCompanionRpcEndpoint(*config);
    // 0 means "auto" in the shared companion config vocabulary; the C++
    // companion resolves auto to a single multithreaded process.
    THROW_ERROR_EXCEPTION_UNLESS(config->CompanionProcessCount <= 1,
        "The C++ companion is single-process; companion_process_count must be 0 (auto) or 1, got %v",
        config->CompanionProcessCount);

    return config;
}

void ValidateCompanionRpcEndpoint(const NCompanion::TCompanionExecutionConfig& config)
{
    if (config.UnixDomainSocketPath) {
        THROW_ERROR_EXCEPTION_UNLESS(NFS::IsAbsolutePath(*config.UnixDomainSocketPath), "Companion unix_domain_socket_path must be absolute");
    } else {
        THROW_ERROR_EXCEPTION_UNLESS(config.Port > 0 && config.Port < 65536, "Companion TCP RPC requires a port between 1 and 65535");
    }
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow::NCompanionServer
