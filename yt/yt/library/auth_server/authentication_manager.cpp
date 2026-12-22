#include "authentication_manager.h"

#include "blackbox_cookie_authenticator.h"
#include "blackbox_service.h"
#include "config.h"
#include "cookie_authenticator.h"
#include "cypress_cookie_manager.h"
#include "cypress_token_authenticator.h"
#include "cypress_user_manager.h"
#include "yc_authenticator.h"
#include "oauth_cookie_authenticator.h"
#include "oauth_token_authenticator.h"
#include "oauth_service.h"
#include "private.h"
#include "ticket_authenticator.h"
#include "token_authenticator.h"

#include <yt/yt/core/rpc/authenticator.h>

#include <yt/yt/library/tvm/service/tvm_manager.h>
#include <yt/yt/library/tvm/service/tvm_service.h>

namespace NYT::NAuth {

using namespace NApi;
using namespace NConcurrency;
using namespace NHttp;
using namespace NProfiling;
using namespace NRpc;

////////////////////////////////////////////////////////////////////////////////

class TAuthenticationManager
    : public IAuthenticationManager
{
public:
    TAuthenticationManager(
        TAuthenticationManagerConfigPtr config,
        IPollerPtr poller,
        NApi::IClientPtr client,
        ITvmServicePtr tvmService)
        : TvmService_(std::move(tvmService))
    {
        std::vector<NRpc::IAuthenticatorPtr> rpcAuthenticators;
        std::vector<ITokenAuthenticatorPtr> tokenAuthenticators;
        std::vector<ICookieAuthenticatorPtr> cookieAuthenticators;

        if (!TvmService_) {
            TvmService_ = config->TvmService
                ? CreateTvmService(config->TvmService, AuthProfiler().WithPrefix("/tvm/remote"))
                : TTvmManager::Get()->TryGetTvmService();
        }

        IBlackboxServicePtr blackboxService;
        if (config->BlackboxService && poller) {
            blackboxService = CreateBlackboxService(
                config->BlackboxService,
                TvmService_,
                poller,
                AuthProfiler().WithPrefix("/blackbox"));
        }

        IOAuthServicePtr oauthService;
        if (config->OAuthService && poller) {
            oauthService = CreateOAuthService(
                config->OAuthService,
                poller,
                AuthProfiler().WithPrefix("/oauth"));
        }

        if (config->CypressCookieManager) {
            CypressCookieManager_ = CreateCypressCookieManager(
                config->CypressCookieManager,
                client,
                AuthProfiler());
            cookieAuthenticators.push_back(CypressCookieManager_->GetCookieAuthenticator());
        }

        if (config->CypressUserManager) {
            CypressUserManager_ = CreateCachingCypressUserManager(
                config->CypressUserManager,
                CreateCypressUserManager(
                    config->CypressUserManager,
                    client),
                AuthProfiler().WithPrefix("/cypress_user_manager/cache"));
        }

        if (config->BlackboxTokenAuthenticator && blackboxService) {
            // COMPAT(gritukan): Set proper values in proxy configs and remove this code.
            if (!TvmService_) {
                config->BlackboxTokenAuthenticator->GetUserTicket = false;
            }

            tokenAuthenticators.push_back(
                CreateCachingTokenAuthenticator(
                    config->BlackboxTokenAuthenticator,
                    CreateBlackboxTokenAuthenticator(
                        config->BlackboxTokenAuthenticator,
                        blackboxService,
                        AuthProfiler().WithPrefix("/blackbox_token_authenticator/remote")),
                    AuthProfiler().WithPrefix("/blackbox_token_authenticator/cache")));
        }

        if (config->CypressTokenAuthenticator && client) {
            tokenAuthenticators.push_back(
                CreateCachingTokenAuthenticator(
                    config->CypressTokenAuthenticator,
                    CreateLegacyCypressTokenAuthenticator(
                        config->CypressTokenAuthenticator,
                        client),
                    AuthProfiler().WithPrefix("/legacy_cypress_token_authenticator/cache")));

            tokenAuthenticators.push_back(
                CreateCachingTokenAuthenticator(
                    config->CypressTokenAuthenticator,
                    CreateCypressTokenAuthenticator(
                        config->CypressTokenAuthenticator,
                        client),
                    AuthProfiler().WithPrefix("/cypress_token_authenticator/cache")));
        }

        if (config->OAuthTokenAuthenticator && oauthService && CypressUserManager_) {
            tokenAuthenticators.push_back(
                CreateCachingTokenAuthenticator(
                    config->OAuthTokenAuthenticator,
                    CreateOAuthTokenAuthenticator(
                        config->OAuthTokenAuthenticator,
                        oauthService,
                        CypressUserManager_),
                    AuthProfiler().WithPrefix("/oauth_token_authenticator/cache")));
        }

        if (config->BlackboxCookieAuthenticator && blackboxService) {
            // COMPAT(gritukan): Set proper values in proxy configs and remove this code.
            if (!TvmService_) {
                config->BlackboxCookieAuthenticator->GetUserTicket = false;
            }

            cookieAuthenticators.push_back(CreateCachingCookieAuthenticator(
                config->BlackboxCookieAuthenticator,
                CreateBlackboxCookieAuthenticator(
                    config->BlackboxCookieAuthenticator,
                    blackboxService),
                AuthProfiler().WithPrefix("/blackbox_cookie_authenticator/cache")));
        }

        if (config->OAuthCookieAuthenticator && oauthService && CypressUserManager_) {
            cookieAuthenticators.push_back(CreateCachingCookieAuthenticator(
                config->OAuthCookieAuthenticator,
                CreateOAuthCookieAuthenticator(
                    config->OAuthCookieAuthenticator,
                    oauthService,
                    CypressUserManager_),
                AuthProfiler().WithPrefix("/oauth_cookie_authenticator/cache")));
        }

        if (blackboxService && config->BlackboxTicketAuthenticator) {
            TicketAuthenticator_ = CreateCachingTicketAuthenticator(
                config->CachingTicketAuthenticator,
                CreateBlackboxTicketAuthenticator(
                    config->BlackboxTicketAuthenticator,
                    blackboxService,
                    TvmService_),
                AuthProfiler().WithPrefix("/blackbox_ticket_authenticator/cache"));
            rpcAuthenticators.push_back(
                CreateTicketAuthenticatorWrapper(TicketAuthenticator_));
        }

        if (config->YCAuthenticator && CypressUserManager_) {
            tokenAuthenticators.push_back(CreateYCIamTokenAuthenticator(
                config->YCAuthenticator,
                poller,
                CypressUserManager_,
                AuthProfiler().WithPrefix("/yc_iam_token")));
            cookieAuthenticators.push_back(CreateYCSessionCookieAuthenticator(
                config->YCAuthenticator,
                poller,
                CypressUserManager_,
                AuthProfiler().WithPrefix("/yc_session_cookie")));
        }

        if (!tokenAuthenticators.empty()) {
            rpcAuthenticators.push_back(CreateTokenAuthenticatorWrapper(
                CreateCompositeTokenAuthenticator(tokenAuthenticators)));
        }

        if (!config->RequireAuthentication) {
            tokenAuthenticators.push_back(CreateNoopTokenAuthenticator());
        }
        TokenAuthenticator_ = CreateCompositeTokenAuthenticator(tokenAuthenticators);

        CookieAuthenticator_ = CreateCompositeCookieAuthenticator(
            std::move(cookieAuthenticators));
        rpcAuthenticators.push_back(CreateCookieAuthenticatorWrapper(CookieAuthenticator_));

        if (!config->RequireAuthentication) {
            rpcAuthenticators.push_back(NRpc::CreateNoopAuthenticator());
        }
        RpcAuthenticator_ = CreateCompositeAuthenticator(std::move(rpcAuthenticators));
    }

    void Start() override
    {
        if (CypressCookieManager_) {
            CypressCookieManager_->Start();
        }
    }

    void Stop() override
    {
        if (CypressCookieManager_) {
            CypressCookieManager_->Stop();
        }
    }

    const NRpc::IAuthenticatorPtr& GetRpcAuthenticator() const override
    {
        return RpcAuthenticator_;
    }

    const ITokenAuthenticatorPtr& GetTokenAuthenticator() const override
    {
        return TokenAuthenticator_;
    }

    const ICookieAuthenticatorPtr& GetCookieAuthenticator() const override
    {
        return CookieAuthenticator_;
    }

    const ITicketAuthenticatorPtr& GetTicketAuthenticator() const override
    {
        return TicketAuthenticator_;
    }

    const ITvmServicePtr& GetTvmService() const override
    {
        return TvmService_;
    }

    const ICypressCookieManagerPtr& GetCypressCookieManager() const override
    {
        return CypressCookieManager_;
    }

    const ICypressUserManagerPtr& GetCypressUserManager() const override
    {
        return CypressUserManager_;
    }

    void Reconfigure(const TAuthenticationManagerDynamicConfigPtr& config) override
    {
        if (TicketAuthenticator_) {
            TicketAuthenticator_->Reconfigure(config->TvmService->UserTicketAuthentication);
        }
    }

private:
    ITvmServicePtr TvmService_;
    NRpc::IAuthenticatorPtr RpcAuthenticator_;
    ITokenAuthenticatorPtr TokenAuthenticator_;
    ICookieAuthenticatorPtr CookieAuthenticator_;
    ITicketAuthenticatorPtr TicketAuthenticator_;
    ITokenAuthenticatorPtr YCIamTokenAuthenticator_;

    ICypressCookieManagerPtr CypressCookieManager_;
    ICypressUserManagerPtr CypressUserManager_;
};

////////////////////////////////////////////////////////////////////////////////

IAuthenticationManagerPtr CreateAuthenticationManager(
    TAuthenticationManagerConfigPtr config,
    IPollerPtr poller,
    NApi::IClientPtr client,
    ITvmServicePtr tvmService)
{
    return New<TAuthenticationManager>(
        std::move(config),
        std::move(poller),
        std::move(client),
        std::move(tvmService));
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NAuth
