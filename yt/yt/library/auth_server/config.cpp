#include "config.h"

#include <yt/yt/library/re2/re2.h>

#include <yt/yt/core/concurrency/config.h>

#include <yt/yt/core/https/config.h>

#include <util/stream/file.h>

#include <util/string/strip.h>

#include <util/system/env.h>

namespace NYT::NAuth {

////////////////////////////////////////////////////////////////////////////////

void TAuthCacheConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("cache_ttl", &TThis::CacheTtl)
        .Default(TDuration::Minutes(5));
    registrar.Parameter("optimistic_cache_ttl", &TThis::OptimisticCacheTtl)
        .Default(TDuration::Minutes(60));
    registrar.Parameter("optimistic_cache_ttl_jitter", &TThis::OptimisticCacheTtlJitter)
        .Default(0.1)
        .InRange(0.0, 1.0);
    registrar.Parameter("error_ttl", &TThis::ErrorTtl)
        .Default(TDuration::Seconds(15));
}

////////////////////////////////////////////////////////////////////////////////

void TBlackboxServiceConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("http_client", &TThis::HttpClient)
        .DefaultNew();
    registrar.Parameter("host", &TThis::Host)
        .Default("blackbox.yandex-team.ru");
    registrar.Parameter("port", &TThis::Port)
        .Default(443);
    registrar.Parameter("secure", &TThis::Secure)
        .Default(true);
    registrar.Parameter("blackbox_service_id", &TThis::BlackboxServiceId)
        .Default("blackbox");
    registrar.Parameter("concurrency_limit", &TThis::ConcurrencyLimit)
        .GreaterThan(0)
        .Default(10);
    registrar.Parameter("request_timeout", &TThis::RequestTimeout)
        .Default(TDuration::Seconds(15));
    registrar.Parameter("attempt_timeout", &TThis::AttemptTimeout)
        .Default(TDuration::Seconds(10));
    registrar.Parameter("backoff_timeout", &TThis::BackoffTimeout)
        .Default(TDuration::Seconds(1));
    registrar.Parameter("use_lowercase_login", &TThis::UseLowercaseLogin)
        .Default(true);
    registrar.Parameter("use_post_requests", &TThis::UsePostRequests)
        .Default(false);

    registrar.Postprocessor([] (TThis* config) {
        config->HttpClient->MaxIdleConnections = 10;
    });
}

////////////////////////////////////////////////////////////////////////////////

void TBlackboxTokenAuthenticatorConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("scope", &TThis::Scope);
    registrar.Parameter("enable_scope_check", &TThis::EnableScopeCheck)
        .Default(true);
    registrar.Parameter("get_user_ticket", &TThis::GetUserTicket)
        .Default(true);
}

////////////////////////////////////////////////////////////////////////////////

void TBlackboxTicketAuthenticatorConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("scopes", &TThis::Scopes)
        .Optional();
    registrar.Parameter("enable_scope_check", &TThis::EnableScopeCheck)
        .Default(false);
}

////////////////////////////////////////////////////////////////////////////////

void TCachingTicketAuthenticatorConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("cache", &TThis::Cache)
        .DefaultCtor([] {
            auto config = New<TAuthCacheConfig>();
            config->CacheTtl = TDuration::Seconds(30);
            config->OptimisticCacheTtl = TDuration::Minutes(5);
            config->ErrorTtl = TDuration::Seconds(15);
            return config;
        });
}

////////////////////////////////////////////////////////////////////////////////

void TCachingTokenAuthenticatorConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("cache", &TThis::Cache)
        .DefaultNew();
    registrar.Parameter("cache_key_mode", &TThis::CacheKeyMode)
        .Default(EBlackboxCacheKeyMode::Credentials);
}

////////////////////////////////////////////////////////////////////////////////

void TCachingBlackboxTokenAuthenticatorConfig::Register(TRegistrar /*registrar*/)
{ }

////////////////////////////////////////////////////////////////////////////////

void TCypressTokenAuthenticatorConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("root_path", &TThis::RootPath)
        .Default();
    registrar.Parameter("realm", &TThis::Realm)
        .Default("cypress");

    registrar.Parameter("secure", &TThis::Secure)
        .Default(true);
}

////////////////////////////////////////////////////////////////////////////////

void TCachingCypressTokenAuthenticatorConfig::Register(TRegistrar /*registrar*/)
{ }

////////////////////////////////////////////////////////////////////////////////

void TOAuthAuthenticatorConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("create_user_if_not_exists", &TThis::CreateUserIfNotExists)
        .Default(true);

    registrar.Parameter("default_user_tags", &TThis::DefaultUserTags)
        .Default();
}

////////////////////////////////////////////////////////////////////////////////

void TOAuthTokenAuthenticatorConfig::Register(TRegistrar /*registrar*/)
{ }

////////////////////////////////////////////////////////////////////////////////

void TCachingOAuthTokenAuthenticatorConfig::Register(TRegistrar /*registrar*/)
{ }

////////////////////////////////////////////////////////////////////////////////

void TBlackboxCookieAuthenticatorConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("enable_sessguard", &TThis::EnableSessguard)
        .Default(false);

    registrar.Parameter("domain", &TThis::Domain)
        .Default("yt.yandex-team.ru");

    registrar.Parameter("csrf_secret", &TThis::CsrfSecret)
        .Default();
    registrar.Parameter("csrf_secret_path", &TThis::CsrfSecretPath)
        .Default();
    registrar.Parameter("csrf_token_ttl", &TThis::CsrfTokenTtl)
        .Default(DefaultCsrfTokenTtl);

    registrar.Parameter("get_user_ticket", &TThis::GetUserTicket)
        .Default(true);
}

////////////////////////////////////////////////////////////////////////////////

void TOAuthCookieAuthenticatorConfig::Register(TRegistrar /*registrar*/)
{ }

////////////////////////////////////////////////////////////////////////////////

void TStringReplacementConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("match_pattern", &TThis::MatchPattern)
        .Default();
    registrar.Parameter("replacement", &TThis::Replacement)
        .Default();

    registrar.Parameter("to_lower", &TThis::ToLower)
        .Default(false);

    registrar.Parameter("to_upper", &TThis::ToUpper)
        .Default(false);

    registrar.Postprocessor([] (TThis* config) {
        auto optionCount = static_cast<bool>(config->MatchPattern) + config->ToLower + config->ToUpper;

        if (optionCount != 1) {
            THROW_ERROR_EXCEPTION("Exactly one of the options \"match_pattern\", \"to_lower\" or \"to_upper\" must be set");
        }
    });
}

////////////////////////////////////////////////////////////////////////////////

void TOAuthServiceConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("retrying_client",  &TThis::RetryingClient)
        .DefaultNew();
    registrar.Parameter("http_client",  &TThis::HttpClient)
        .DefaultNew();

    registrar.Parameter("host", &TThis::Host)
        .NonEmpty();
    registrar.Parameter("port", &TThis::Port)
        .Default(80);
    registrar.Parameter("secure", &TThis::Secure)
        .Default(false);

    registrar.Parameter("authorization_header_prefix", &TThis::AuthorizationHeaderPrefix)
        .Default("Bearer");
    registrar.Parameter("user_info_endpoint", &TThis::UserInfoEndpoint)
        .Default("user/info");
    registrar.Parameter("user_info_login_field", &TThis::UserInfoLoginField)
        .Default("nickname");
    registrar.Parameter("user_info_subject_field", &TThis::UserInfoSubjectField)
        .Optional();
    registrar.Parameter("user_info_error_field", &TThis::UserInfoErrorField)
        .Optional();

    registrar.Parameter("login_transformations", &TThis::LoginTransformations)
        .Default();
}

////////////////////////////////////////////////////////////////////////////////

void TCypressUserManagerConfig::Register(TRegistrar /*registrar*/)
{ }

////////////////////////////////////////////////////////////////////////////////

void TUserExistenceCheckCacheConfig::Register(TRegistrar registrar)
{
    // We register parameters with names reflecting both, TAuthCache and TAsyncExpiringCache.
    registrar.Parameter("expire_after_successful_update_time", &TThis::ExpireAfterSuccessfulUpdateTime)
        .Alias("cache_ttl")
        .Default(TDuration::Minutes(1));

    registrar.Parameter("expire_after_access_time", &TThis::ExpireAfterAccessTime)
        .Alias("optimistic_cache_ttl")
        .Default(TDuration::Minutes(10));
}

TAsyncExpiringCacheConfigPtr TUserExistenceCheckCacheConfig::ToAsyncExpiringCacheConfig() const
{
    auto config = New<TAsyncExpiringCacheConfig>();
    config->ExpireAfterAccessTime = ExpireAfterAccessTime;
    config->ExpireAfterSuccessfulUpdateTime = ExpireAfterSuccessfulUpdateTime;
    return config;
}

////////////////////////////////////////////////////////////////////////////////

void TCachingCypressUserManagerConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("cache", &TThis::Cache)
        .DefaultNew();
}

////////////////////////////////////////////////////////////////////////////////

void TCachingBlackboxCookieAuthenticatorConfig::Register(TRegistrar /*registrar*/)
{ }

////////////////////////////////////////////////////////////////////////////////

void TCachingOAuthCookieAuthenticatorConfig::Register(TRegistrar /*registrar*/)
{ }

////////////////////////////////////////////////////////////////////////////////

void TCachingCookieAuthenticatorConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("cache", &TThis::Cache)
        .DefaultNew();
    registrar.Parameter("cache_key_mode", &TThis::CacheKeyMode)
        .Default(EBlackboxCacheKeyMode::Credentials);
}

////////////////////////////////////////////////////////////////////////////////

void TDefaultSecretVaultServiceConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("host", &TThis::Host)
        .Default("vault-api.passport.yandex.net");
    registrar.Parameter("port", &TThis::Port)
        .Default(443);
    registrar.Parameter("secure", &TThis::Secure)
        .Default(true);
    registrar.Parameter("http_client", &TThis::HttpClient)
        .DefaultNew();
    registrar.Parameter("request_timeout", &TThis::RequestTimeout)
        .Default(TDuration::Seconds(3));
    registrar.Parameter("vault_service_id", &TThis::VaultServiceId)
        .Default("yav");
    registrar.Parameter("consumer", &TThis::Consumer)
        .Optional();
    registrar.Parameter("enable_revocation", &TThis::EnableRevocation)
        .Default(true);
    registrar.Parameter("default_tvm_id_for_new_tokens", &TThis::DefaultTvmIdForNewTokens)
        .Default();
    registrar.Parameter("default_tvm_id_for_existing_tokens", &TThis::DefaultTvmIdForExistingTokens)
        .Default();
}

////////////////////////////////////////////////////////////////////////////////

void TBatchingSecretVaultServiceConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("batch_delay", &TThis::BatchDelay)
        .Default(TDuration::MilliSeconds(100));
    registrar.Parameter("max_subrequests_per_request", &TThis::MaxSubrequestsPerRequest)
        .Default(100)
        .GreaterThan(0);
    registrar.Parameter("requests_throttler", &TThis::RequestsThrottler)
        .DefaultNew();

    registrar.Preprocessor([] (TThis* config) {
        config->RequestsThrottler->Limit = 100;
    });
}

////////////////////////////////////////////////////////////////////////////////

void TCachingSecretVaultServiceConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("cache", &TThis::Cache)
        .DefaultNew();

    registrar.Preprocessor([] (TThis* config) {
        config->Cache->RefreshTime = std::nullopt;
        config->Cache->ExpirationPeriod = std::nullopt;
        config->Cache->ExpireAfterAccessTime = TDuration::Seconds(60);
        config->Cache->ExpireAfterSuccessfulUpdateTime = TDuration::Seconds(60);
        config->Cache->ExpireAfterFailedUpdateTime = TDuration::Seconds(60);
    });
}

////////////////////////////////////////////////////////////////////////////////

void TCypressPasswordAuthenticatorConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("enabled", &TThis::Enabled)
        .Default(true);
}

////////////////////////////////////////////////////////////////////////////////

std::string TLdapServiceConfig::GetAdminPassword() const
{
    // The password is passed through verbatim: trailing whitespace may well be
    // part of it, and silently trimming a secret would turn a valid password into
    // an inexplicable authentication failure.
    std::string password;
    if (AdminPasswordPath) {
        TFileInput input(*AdminPasswordPath);
        password = input.ReadAll();
    } else if (AdminPasswordEnvVar) {
        // TODO(babenko): migrate to std::string
        auto value = TryGetEnv(TString(*AdminPasswordEnvVar));
        if (!value) {
            THROW_ERROR_EXCEPTION(
                "Environment variable %Qv specified in \"admin_password_env_var\" is not set",
                *AdminPasswordEnvVar);
        }
        password = std::string(*value);
    } else {
        YT_VERIFY(false, "One of \"admin_password_path\" or \"admin_password_env_var\" must be set");
    }

    // An empty password would be sent as an unauthenticated simple bind per
    // RFC 4513 §5.1.2 — Active Directory accepts that with LDAP_SUCCESS but keeps
    // the session anonymous, then rejects the subsequent search with "successful
    // bind must be completed on the connection". Fail loudly instead.
    if (password.empty()) {
        THROW_ERROR_EXCEPTION("LDAP admin password is empty")
            .With("source",
                AdminPasswordPath
                    ? Format("file %Qv", *AdminPasswordPath)
                    : Format("env var %Qv", *AdminPasswordEnvVar));
    }
    return password;
}

void TLdapServiceConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("host", &TThis::Host)
        .NonEmpty();
    registrar.Parameter("port", &TThis::Port)
        .Optional();
    registrar.Parameter("encryption", &TThis::Encryption)
        .Default(ELdapEncryption::None);
    registrar.Parameter("enable_referrals", &TThis::EnableReferrals)
        .Default(false);
    registrar.Parameter("ca", &TThis::CertificateAuthority)
        .Optional();
    registrar.Parameter("admin_dn", &TThis::AdminDn)
        .NonEmpty();
    registrar.Parameter("admin_password_path", &TThis::AdminPasswordPath)
        .Optional();
    registrar.Parameter("admin_password_env_var", &TThis::AdminPasswordEnvVar)
        .Optional();
    registrar.Parameter("search_base", &TThis::SearchBase)
        .NonEmpty();
    registrar.Parameter("search_filter", &TThis::SearchFilter)
        .Default("(uid={login})");
    registrar.Parameter("request_timeout", &TThis::RequestTimeout)
        .Default(TDuration::Seconds(10));

    registrar.Postprocessor([] (TThis* config) {
        if (!config->Port) {
            config->Port = (config->Encryption == ELdapEncryption::Ldaps) ? 636 : 389;
        }
        if (static_cast<int>(config->AdminPasswordPath.has_value()) +
            static_cast<int>(config->AdminPasswordEnvVar.has_value()) != 1)
        {
            THROW_ERROR_EXCEPTION(
                "Exactly one of \"admin_password_path\" or \"admin_password_env_var\" must be set");
        }
    });
}

////////////////////////////////////////////////////////////////////////////////

void TCypressCookieStoreConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("full_fetch_period", &TThis::FullFetchPeriod)
        .Default(TDuration::Minutes(5));

    registrar.Parameter("error_eviction_time", &TThis::ErrorEvictionTime)
        .Default(TDuration::Minutes(1));
}

////////////////////////////////////////////////////////////////////////////////

void TCypressCookieGeneratorConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("cookie_expiration_timeout", &TThis::CookieExpirationTimeout)
        .Default(TDuration::Days(90));
    registrar.Parameter("cookie_renewal_period", &TThis::CookieRenewalPeriod)
        .Default(TDuration::Days(30));

    registrar.Parameter("secure", &TThis::Secure)
        .Default(true);

    registrar.Parameter("http_only", &TThis::HttpOnly)
        .Default(true);

    registrar.Parameter("domain", &TThis::Domain)
        .Default();
    registrar.Parameter("path", &TThis::Path)
        .Default("/");

    registrar.Parameter("ldap_cookie_expiration_timeout", &TThis::LdapCookieExpirationTimeout)
        .Default(TDuration::Hours(8));

    registrar.Parameter("redirect_url", &TThis::RedirectUrl)
        .Default();

    registrar.Postprocessor([] (TThis* config) {
        if (config->CookieRenewalPeriod > config->CookieExpirationTimeout) {
            THROW_ERROR_EXCEPTION(
                "\"cookie_renewal_period\" cannot be greater than \"cookie_expiration_timeout\"");
        }
    });
}

////////////////////////////////////////////////////////////////////////////////

void TCypressCookieManagerConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("cookie_store", &TThis::CookieStore)
        .DefaultNew();
    registrar.Parameter("cookie_generator", &TThis::CookieGenerator)
        .DefaultNew();
    registrar.Parameter("cookie_authenticator", &TThis::CookieAuthenticator)
        .DefaultNew();
}

////////////////////////////////////////////////////////////////////////////////

void TYCAuthenticatorConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("retrying_client",  &TThis::RetryingClient)
        .DefaultNew();
    registrar.Parameter("http_client",  &TThis::HttpClient)
        .DefaultNew();

    registrar.Parameter("host", &TThis::Host)
        .NonEmpty();
    registrar.Parameter("port", &TThis::Port)
        .Default(80);
    registrar.Parameter("secure", &TThis::Secure)
        .Default(false);

    registrar.Parameter("check_user_exists", &TThis::CheckUserExists)
        .Default(true);
    registrar.Parameter("create_user_if_not_exists", &TThis::CreateUserIfNotExists)
        .Default(true);
    registrar.Parameter("add_user_to_groups", &TThis::AddUserToGroups)
        .Default(true);

    registrar.Parameter("default_user_tags", &TThis::DefaultUserTags)
        .Default({"iam_user"});

    registrar.Parameter("retry_all_server_errors", &TThis::RetryAllServerErrors)
        .Default(true);
    registrar.Parameter("retry_status_codes", &TThis::RetryStatusCodes)
        .Default();
}

////////////////////////////////////////////////////////////////////////////////

std::string TAuthenticationManagerConfig::LoadCsrfSecret() const
{
    if (!BlackboxCookieAuthenticator) {
        return {};
    }

    const auto& config = *BlackboxCookieAuthenticator;
    if (!config.CsrfSecretPath) {
        return config.CsrfSecret.value_or("");
    }

    TFileInput input(*config.CsrfSecretPath);
    auto secret = StripString(input.ReadAll());
    if (secret.empty()) {
        THROW_ERROR_EXCEPTION("CSRF secret file %Qv is empty", *config.CsrfSecretPath);
    }
    if (config.CsrfSecret && *config.CsrfSecret != secret) {
        THROW_ERROR_EXCEPTION("CSRF secret file %Qv does not match csrf_secret", *config.CsrfSecretPath);
    }
    return secret;
}

TInstant TAuthenticationManagerConfig::GetCsrfTokenExpirationTime() const
{
    if (BlackboxCookieAuthenticator) {
        return TInstant::Now() - BlackboxCookieAuthenticator->CsrfTokenTtl;
    }

    return TInstant::Now() - DefaultCsrfTokenTtl;
}

void TAuthenticationManagerConfig::Register(TRegistrar registrar)
{
    // COMPAT(prime@)
    registrar.Parameter("require_authentication", &TThis::RequireAuthentication)
        .Alias("enable_authentication")
        .Default(true);
    registrar.Parameter("blackbox_token_authenticator", &TThis::BlackboxTokenAuthenticator)
        .Alias("token_authenticator")
        .Optional();
    registrar.Parameter("blackbox_cookie_authenticator", &TThis::BlackboxCookieAuthenticator)
        .Alias("cookie_authenticator")
        .DefaultNew();
    registrar.Parameter("blackbox_service", &TThis::BlackboxService)
        .Alias("blackbox")
        .DefaultNew();
    registrar.Parameter("cypress_token_authenticator", &TThis::CypressTokenAuthenticator)
        .Optional();
    registrar.Parameter("tvm_service", &TThis::TvmService)
        .Optional();
    registrar.Parameter("blackbox_ticket_authenticator", &TThis::BlackboxTicketAuthenticator)
        .Optional();
    registrar.Parameter("caching_ticket_authenticator", &TThis::CachingTicketAuthenticator)
        .DefaultNew();
    registrar.Parameter("cypress_cookie_manager", &TThis::CypressCookieManager)
        .Default();
    registrar.Parameter("oauth_cookie_authenticator", &TThis::OAuthCookieAuthenticator)
        .Optional();
    registrar.Parameter("oauth_token_authenticator", &TThis::OAuthTokenAuthenticator)
        .Optional();
    registrar.Parameter("oauth_service", &TThis::OAuthService)
        .Optional();
    registrar.Parameter("yc_iam_token_authenticator", &TThis::YCAuthenticator)
        .Alias("yc_authenticator")
        .Optional();
    registrar.Parameter("cypress_user_manager", &TThis::CypressUserManager)
        .Optional();
    registrar.Parameter("cypress_password_authenticator", &TThis::CypressPasswordAuthenticator)
        .DefaultNew();
    registrar.Parameter("ldap_service", &TThis::LdapService)
        .Optional();
}

////////////////////////////////////////////////////////////////////////////////

void TAuthenticationManagerDynamicConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("tvm_service", &TThis::TvmService)
        .DefaultNew();
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NAuth
