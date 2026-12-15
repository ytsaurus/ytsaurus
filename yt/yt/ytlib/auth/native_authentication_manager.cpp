#include "native_authentication_manager.h"

#include "config.h"
#include "private.h"

#include <yt/yt/library/auth_server/private.h>

#include <yt/yt/library/tvm/service/tvm_manager.h>

namespace NYT::NAuth {

////////////////////////////////////////////////////////////////////////////////

constinit const auto Logger = NativeAuthLogger;

////////////////////////////////////////////////////////////////////////////////

TNativeAuthenticationManager* TNativeAuthenticationManager::Get()
{
    return Singleton<TNativeAuthenticationManager>();
}

IDynamicTvmServicePtr TNativeAuthenticationManager::CreateTvmService(const TTvmServiceConfigPtr& config)
{
    if (!config) {
        return nullptr;
    }

    auto appliedConfig = CloneYsonStruct(config);
    appliedConfig->ClientEnableServiceTicketFetching = true;
    auto selfTvmId = appliedConfig->GetClientSelfId();
    THROW_ERROR_EXCEPTION_IF(!selfTvmId, "Self TVM id is not set");
    YT_VERIFY(appliedConfig->ClientDstMap.emplace("self", *selfTvmId).second);
    return CreateDynamicTvmService(appliedConfig, AuthProfiler().WithPrefix("/native_tvm"));
}

void TNativeAuthenticationManager::Configure(const TNativeAuthenticationManagerConfigPtr& config)
{
    TvmService_.Store(CreateTvmService(config->TvmService));
    EnableValidation_.store(config->EnableValidation);
    EnableSubmission_.store(config->EnableSubmission);
    WarnOnUnauthenticated_.store(config->WarnOnUnauthenticated);
}

void TNativeAuthenticationManager::Reconfigure(const TNativeAuthenticationManagerDynamicConfigPtr& config)
{
    if (config->EnableValidation) {
        EnableValidation_.store(*config->EnableValidation);
    }
    if (config->EnableSubmission) {
        EnableSubmission_.store(*config->EnableSubmission);
    }
    if (config->WarnOnUnauthenticated) {
        WarnOnUnauthenticated_.store(*config->WarnOnUnauthenticated);
    }
    if (EnableValidation_.load() && !EnableSubmission_.load()) {
        YT_TLOG_WARNING("Disabling ticket validation automatically when submission is disabled");
        EnableValidation_.store(false);
    }
}

IDynamicTvmServicePtr TNativeAuthenticationManager::TryGetTvmService() const
{
    if (auto service = TvmService_.Acquire()) {
        return service;
    }

    return TTvmManager::Get()->TryGetDynamicTvmService();
}

void TNativeAuthenticationManager::SetTvmService(IDynamicTvmServicePtr tvmService)
{
    TvmService_.Store(std::move(tvmService));
}

bool TNativeAuthenticationManager::IsValidationEnabled() const
{
    return EnableValidation_.load(std::memory_order::relaxed);
}

bool TNativeAuthenticationManager::IsSubmissionEnabled() const
{
    return EnableSubmission_.load(std::memory_order::relaxed);
}

bool TNativeAuthenticationManager::WarnOnUnauthenticated() const
{
    return WarnOnUnauthenticated_.load(std::memory_order::relaxed);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NAuth
