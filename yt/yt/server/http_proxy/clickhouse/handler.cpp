#include "handler.h"

#include "config.h"
#include "discovery_cache.h"

#include <yt/yt/server/http_proxy/bootstrap.h>
#include <yt/yt/server/http_proxy/coordinator.h>
#include <yt/yt/server/http_proxy/http_authenticator.h>

#include <yt/yt/ytlib/api/native/config.h>
#include <yt/yt/ytlib/api/native/connection.h>

#include <yt/yt/ytlib/auth/native_authentication_manager.h>

#include <yt/yt/ytlib/scheduler/helpers.h>

#include <yt/yt/ytlib/security_client/permission_cache.h>

#include <yt/yt/library/auth_server/config.h>
#include <yt/yt/library/auth_server/helpers.h>
#include <yt/yt/library/auth_server/token_authenticator.h>

#include <yt/yt/library/clickhouse_discovery/discovery.h>
#include <yt/yt/library/clickhouse_discovery/helpers.h>

#include <yt/yt/client/api/client.h>

#include <yt/yt/client/scheduler/operation_cache.h>

#include <yt/yt/core/http/client.h>
#include <yt/yt/core/http/helpers.h>

#include <yt/yt/core/logging/fluent_log.h>
#include <yt/yt/core/logging/log.h>

#include <yt/yt/core/concurrency/periodic_executor.h>
#include <yt/yt/core/concurrency/async_stream_helpers.h>

#include <yt/yt/core/rpc/bus/channel.h>
#include <yt/yt/core/rpc/caching_channel_factory.h>

#include <yt/yt/core/bus/tcp/config.h>

#include <library/cpp/string_utils/base64/base64.h>

#include <library/cpp/cgiparam/cgiparam.h>

#include <util/string/cast.h>
#include <util/string/vector.h>

#include <util/random/random.h>

namespace NYT::NHttpProxy::NClickHouse {

using namespace NApi;
using namespace NClickHouseServer;
using namespace NConcurrency;
using namespace NHttp;
using namespace NYTree;
using namespace NYson;
using namespace NProfiling;
using namespace NLogging;
using namespace NYPath;
using namespace NTracing;
using namespace NScheduler;
using namespace NSecurityClient;
using namespace NRpc::NBus;
using namespace NDiscoveryClient;

////////////////////////////////////////////////////////////////////////////////

namespace {

YT_DEFINE_LEAKY_GLOBAL(const TLogger, ClickHouseUnstructuredLogger, "ClickHouseProxy");
YT_DEFINE_LEAKY_GLOBAL(const TLogger, ClickHouseStructuredLogger, "ClickHouseProxyStructured");
YT_DEFINE_LEAKY_GLOBAL(const TProfiler, ClickHouseProxyProfiler, "/clickhouse_proxy");

DEFINE_ENUM(ERetryState,
    (Retrying)
    (FailedToPickInstance)
    (ForceUpdated)
    (CacheInvalidated)
    (Success)
);

using TClusterSecretKey = std::pair<std::string, TOperationId>;

class TClusterSecretCache
    : public TAsyncExpiringCache<TClusterSecretKey, std::string>
{
public:
    TClusterSecretCache(
        TAsyncExpiringCacheConfigPtr config,
        IInvokerPtr invoker,
        NApi::IClientPtr client,
        NYPath::TYPath strawberryPath)
        : TAsyncExpiringCache(
            std::move(config),
            std::move(invoker),
            ClickHouseUnstructuredLogger().WithTag("Cache", "ClusterSecret"),
            ClickHouseProxyProfiler().WithPrefix("/cluster_secret_cache"))
        , Client_(std::move(client))
        , StrawberryPath_(std::move(strawberryPath))
    { }

private:
    const NApi::IClientPtr Client_;
    const NYPath::TYPath StrawberryPath_;

    TFuture<std::string> DoGet(const TClusterSecretKey& key, bool /*isPeriodicUpdate*/) noexcept override
    {
        const auto& [alias, operationId] = key;
        return Client_->GetNode(Format("%v/%v/cluster_secrets/operations/%v",
            StrawberryPath_, ToYPathLiteral(alias), operationId))
            .Apply(BIND([] (const TYsonString& value) {
                // Do not attach parser errors: they can contain the secret.
                std::string secret;
                try {
                    secret = ConvertTo<std::string>(value);
                } catch (...) {
                    THROW_ERROR_EXCEPTION("Malformed clique credentials");
                }
                if (secret.size() < 32) {
                    THROW_ERROR_EXCEPTION("Invalid clique credentials");
                }
                return secret;
            }));
    }
};

} // namespace

////////////////////////////////////////////////////////////////////////////////

class TClickHouseContext
    : public TRefCounted
{
public:
    TClickHouseContext(
        const IRequestPtr& req,
        const IResponseWriterPtr& rsp,
        const TDynamicClickHouseConfigPtr& config,
        TBootstrap* bootstrap,
        const TOperationCachePtr& operationCache,
        const TPermissionCachePtr& permissionCache,
        const TDiscoveryCachePtr discoveryCache,
        const TCounter forceUpdateCounter,
        const TCounter bannedCounter,
        const TClickHouseHandlerPtr& handler,
        IInvokerPtr controlInvoker,
        NLogging::TLogger logger)
        : Logger(logger)
        , Request_(req)
        , Response_(rsp)
        , Config_(config)
        , Bootstrap_(bootstrap)
        , HttpClient_(CreateClient(Config_->HttpClient, Bootstrap_->GetPoller()))
        , OperationCache_(operationCache)
        , PermissionCache_(permissionCache)
        , DiscoveryCache_(discoveryCache)
        , ForceUpdateCounter_(forceUpdateCounter)
        , BannedCounter_(bannedCounter)
        , ControlInvoker_(controlInvoker)
        , IsLegacyQueryHandler_(!bootstrap->IsChytApiServerAddress(req->GetRemoteAddress()) && req->GetUrl().Path.StartsWith("/query"))
        , AllowGetRequests_(!IsLegacyQueryHandler_) // In case of the non-legacy handler GET-requests are allowed by default.
        , Handler_(handler)
    {
        if (auto* traceParent = req->GetHeaders()->Find("traceparent")) {
            YT_TLOG_INFO("Request contains traceparent header")
                .With("Traceparent", *traceParent);
        }

        if (auto* xRequestId = req->GetHeaders()->Find("X-Request-Id")) {
            YT_TLOG_INFO("Request contains X-Request-Id header")
                .With("XRequestId", *xRequestId);
        }
    }

    void ProcessRequest()
    {
        if (!TryPrepare()) {
            YT_TLOG_INFO("Failed to prepare context")
                .With(ResponseError_);
            return;
        }

        if (!TryForwardRequest()) {
            YT_TLOG_INFO("Failed to forward request")
                .With(ResponseError_);
            return;
        }

        if (!TryForwardProxiedResponse()) {
            YT_TLOG_INFO("Failed to forward proxied response")
                .With(ResponseError_);
            return;
        }
    }

    void LogStructuredRequest()
    {
        LogStructuredEventFluently(ClickHouseStructuredLogger(), ELogLevel::Info)
            .Item("request_id").Value(Request_->GetRequestId())
            .OptionalItem("authenticated_user", !User_.empty() ? std::make_optional(User_) : std::nullopt)
            .OptionalItem("token_hash", !Token_.empty() ? std::make_optional(NAuth::GetCryptoHash(Token_)) : std::nullopt)
            .Item("proxy_address").Value(Bootstrap_->GetCoordinator()->GetSelfEntry()->GetHost())
            .Item("client_address").Value(ToString(Request_->GetRemoteAddress()))
            .OptionalItem("user_agent", FindUserAgent(Request_))
            .Item("http_method").Value(Request_->GetMethod())
            .Item("is_https").Value(Request_->IsHttps())

            .Item("in_bytes").Value(Request_->GetReadByteCount())
            .Item("out_bytes").Value(Response_->GetWriteByteCount())

            .OptionalItem("trace_id", TryGetCurrentTraceContext() ?
                std::make_optional(GetCurrentTraceContext()->GetTraceId()) :
                std::nullopt)
            .OptionalItem("query_id", ProxiedResponse_ && ProxiedResponse_->GetHeaders()->Find("X-ClickHouse-Query-Id") ?
                std::make_optional(ProxiedResponse_->GetHeaders()->GetOrThrow("X-ClickHouse-Query-Id")) :
                std::nullopt)
            .OptionalItem("clique_alias", CliqueAlias_)
            .OptionalItem("clique_id", OperationId_ ? std::make_optional(OperationId_) : std::nullopt)
            .OptionalItem("coordinator_id", !InstanceId_.empty() ? std::make_optional(InstanceId_) : std::nullopt)
            .OptionalItem("coordinator_address", !InstanceHost_.empty() ? std::make_optional(InstanceHost_) : std::nullopt)
            .OptionalItem("proxied_request_url", !ProxiedRequestUrl_.empty() ?
                std::make_optional(ProxiedRequestUrl_) :
                std::nullopt)
            .OptionalItem("retry_count", RetryCount_ >= 0 ? std::make_optional(RetryCount_) : std::nullopt)

            .Item("http_code").Value(static_cast<int>(Response_->GetStatus().value_or(EStatusCode::OK)))
            .Item("start_time").Value(Request_->GetStartTime())
            .Item("duration").Value(static_cast<i64>((TInstant::Now() - Request_->GetStartTime()).MicroSeconds()))
            .OptionalItem("error_code", !ResponseError_.IsOK() ?
                std::make_optional(static_cast<int>(ResponseError_.GetCode())) :
                std::nullopt)
            .OptionalItem("error", !ResponseError_.IsOK() ? std::make_optional(ResponseError_) : std::nullopt)

            .OptionalItem("datalens_real_user", FindHeader(Request_, "X-DataLens-Real-User"))
            .OptionalItem("x_request_id", FindHeader(Request_, "X-Request-Id"))
            .OptionalItem("yql_operation_id", FindHeader(Request_, "X-YQL-Operation-ID"));
    }

    const std::string& GetUser() const
    {
        return User_;
    }

private:
    TLogger Logger;
    const IRequestPtr& Request_;
    const IResponseWriterPtr& Response_;
    const TDynamicClickHouseConfigPtr& Config_;
    TBootstrap* const Bootstrap_;
    NHttp::IClientPtr HttpClient_;
    const TOperationCachePtr OperationCache_;
    const TPermissionCachePtr PermissionCache_;
    const TDiscoveryCachePtr DiscoveryCache_;
    const TCounter ForceUpdateCounter_;
    const TCounter BannedCounter_;
    IInvokerPtr ControlInvoker_;

    // These fields contain the request details after parsing CGI params and headers.
    TCgiParameters CgiParameters_;

    TOperationId OperationId_;
    std::optional<std::string> CliqueAlias_;

    TYsonString OperationAcl_;

    std::optional<size_t> JobCookie_;

    // "/query" handler in YT http proxy is considered to be legacy.
    bool IsLegacyQueryHandler_;

    // For backward compatibility we allow GET requests when Auth is performed via token or cgi parameters.
    bool AllowGetRequests_;

    // Token is provided via header "Authorization" or via cgi parameter "password".
    // If empty, the authentication will be performed via Cookie.
    std::string Token_;
    std::string User_;
    std::string InstanceId_;
    std::string InstanceHost_;
    std::string InstanceHttpPort_;
    TCachedDiscoveryPtr Discovery_;
    TClickHouseHandlerPtr Handler_;

    static const inline std::vector<std::string> DiscoveryAttributes_ = std::vector<std::string>{
        "host",
        "http_port",
        "job_cookie",
        "clique_incarnation",
        "query_sticky_group_size",
    };

    // These fields define the proxied request issued to a randomly chosen instance.
    std::string ProxiedRequestUrl_;
    TSharedRef ProxiedRequestBody_;
    THeadersPtr ProxiedRequestHeaders_;

    //! Response from a chosen instance.
    IResponsePtr ProxiedResponse_;

    std::vector<TError> RequestErrors_;
    TError ResponseError_;

    using TInstanceMap = THashMap<std::string, NYTree::IAttributeDictionaryPtr>;
    TInstanceMap Instances_;

    // Fields for structured log only.
    int RetryCount_ = -1;
    std::string TokenHash_;

    void ReplyWithError(EStatusCode statusCode, const TError& error)
    {
        YT_TLOG_DEBUG("Request failed")
            .With("StatusCode", statusCode)
            .With(error);
        ResponseError_ = error;

        FillYTErrorHeaders(Response_, error);
        Response_->SetStatus(statusCode);

        // TODO(dakovalkov): Do not throw error here.
        WaitFor(Response_->WriteBody(TSharedRef::FromString(ToString(error))))
            .ThrowOnError();
    }

    void PushError(TError error)
    {
        YT_TLOG_INFO("Error while handling query")
            .With(error);
        RequestErrors_.emplace_back(error);
    }

    struct TUserAndToken
    {
        std::string User;
        std::string Token;
    };

    TErrorOr<TUserAndToken> ParseUserAndTokenFromAuthorizationHeader(TStringBuf authorization) const
    {
        TErrorOr<TUserAndToken> result;

        YT_TLOG_DEBUG("Parsing token from Authorization header");
        // Two supported Authorization kinds are "Basic <base64(clique-id:oauth-token)>" and "OAuth <oauth-token>".
        auto authorizationTypeAndCredentials = SplitString(TString(authorization), " ", 2);
        const auto& authorizationType = authorizationTypeAndCredentials[0];
        if (authorizationType == "OAuth" && authorizationTypeAndCredentials.size() == 2) {
            result = TUserAndToken{.Token=std::move(authorizationTypeAndCredentials[1])};

        } else if (authorizationType == "Basic" && authorizationTypeAndCredentials.size() == 2) {
            const auto& credentials = authorizationTypeAndCredentials[1];
            auto credentialsDecoded = Base64Decode(credentials);
            auto userAndToken = SplitString(credentialsDecoded, ":", 2);
            if (userAndToken.size() == 2) {
                result = TUserAndToken{.User=std::move(userAndToken[0]), .Token=std::move(userAndToken[1])};
            } else {
                return TError(
                    "Wrong 'Basic' authorization header format; 'default:<oauth-token>' encoded with base64 expected")
                    .With("credentials_decoded", credentialsDecoded);
            }

        } else {
            return TError("Unsupported authorization header type %Qv",
                authorizationType)
                .With("token_count", authorizationTypeAndCredentials.size());
        }
        YT_TLOG_DEBUG("Token parsed")
            .With("AuthorizationType", authorizationType);

        return result;
    }

    bool TryPrepare()
    {
        try {
            CgiParameters_ = TCgiParameters(Request_->GetUrl().RawQuery);

            if (!TryGetAuthorizationAndCliqueSpecification()) {
                return false;
            }

            if (!TryAuthenticate()) {
                return false;
            }

            if (!TryCheckMethod()) {
                return false;
            }

            if (!TryGetOperation()) {
                return false;
            }

            if (!TryAuthorize()) {
                return false;
            }

            bool isDatalens = false;
            // TODO(max42): remove this when DataLens makes proper authorization. Duh.
            if (auto* header = Request_->GetHeaders()->Find("X-DataLens-Real-User")) {
                YT_TLOG_DEBUG("Header contains DataLens real username")
                    .With("RealUser", *header);
                isDatalens = true;
            }

            ProxiedRequestBody_ = Request_->ReadAll();

            ProxiedRequestHeaders_ = Request_->GetHeaders()->Duplicate();
            // User authentication is done on proxy only. We do not need to send the token to the clique.
            // Instead, we send the authenticated username via "X-Clickhouse-User" header.
            ProxiedRequestHeaders_->Remove("Authorization");
            ProxiedRequestHeaders_->Remove("X-Clickhouse-Key");
            ProxiedRequestHeaders_->Remove(NHeaders::ServiceTicketHeaderName);
            ProxiedRequestHeaders_->Remove(NHeaders::UserTicketHeaderName);

            auto* authenticationManager = NAuth::TNativeAuthenticationManager::Get();
            if (Config_->EnableServiceTicketSubmission && authenticationManager->IsSubmissionEnabled()) {
                auto tvmId = Bootstrap_->GetNativeConnection()->GetTvmId();
                if (auto tvmService = authenticationManager->TryGetTvmService(); tvmService && tvmId) {
                    ProxiedRequestHeaders_->Set(
                        NHeaders::ServiceTicketHeaderName,
                        tvmService->GetServiceTicket(*tvmId));
                }
            }

            auto clusterSecret = WaitFor(Handler_->GetClusterSecret(*CliqueAlias_, OperationId_));
            if (!clusterSecret.IsOK()) {
                ReplyWithError(EStatusCode::ServiceUnavailable,
                    TError("Failed to obtain clique credentials")
                        .With("operation_id", OperationId_));
                return false;
            }
            ProxiedRequestHeaders_->Set("X-Clickhouse-Key", clusterSecret.Value());
            ProxiedRequestHeaders_->Set("X-Clickhouse-User", User_);
            // In rare cases the request can be sent to an instance from another clique.
            // Setting 'expected clique id' helps to detect these situations and reject the request.
            ProxiedRequestHeaders_->Set("X-Clique-Id", ToString(OperationId_));
            // Status '100 Continue' is not handled properly in our HttpClient.
            // Remove 'Expect' header to prevent such response status.
            ProxiedRequestHeaders_->Remove("Expect");

            if (IsLegacyQueryHandler_) {
                // Don't forward, in legacy version it is used for clique-alias.
                CgiParameters_.EraseAll("database");
            }
            CgiParameters_.EraseAll("query_id");
            CgiParameters_.EraseAll("span_id");
            CgiParameters_.EraseAll("user");
            CgiParameters_.EraseAll("password");

            auto* traceContext = TryGetCurrentTraceContext();
            YT_VERIFY(traceContext);
            traceContext->AddTag("user", User_);
            traceContext->AddTag("clique_id", OperationId_);
            traceContext->AddTag("clique_alias", *CliqueAlias_);

            if (isDatalens) {
                if (auto tracingOverride = Config_->DatalensTracingOverride) {
                    traceContext->SetSampled(*tracingOverride);
                }
            } else {
                if (CgiParameters_.Has("chyt.enable_tracing")) {
                    auto enableTracing = CgiParameters_.Get("chyt.enable_tracing");
                    traceContext->SetSampled(enableTracing == "1");
                } else {
                    Bootstrap_->GetCoordinator()->GetTraceSampler()->SampleTraceContext(User_, traceContext);
                }
            }

            // COMPAT(max42): remove this, name is misleading.
            ProxiedRequestHeaders_->Set("X-Yt-Request-Id", ToString(Request_->GetRequestId()));

            auto traceIdString = ToString(traceContext->GetTraceId());
            auto spanIdString = Format("%" PRIx64, traceContext->GetSpanId());
            auto sampledString = ToString(traceContext->IsSampled());
            YT_TLOG_INFO("Proxied request tracing parameters")
                .With("TraceId", traceIdString)
                .With("SpanId", spanIdString)
                .With("Sampled", sampledString);

            ProxiedRequestHeaders_->Set("X-Yt-Trace-Id", traceIdString);
            ProxiedRequestHeaders_->Set("X-Yt-Span-Id", spanIdString);
            ProxiedRequestHeaders_->Set("X-Yt-Sampled", ToString(traceContext->IsSampled()));
        } catch (const std::exception& ex) {
            ReplyWithError(EStatusCode::InternalServerError, TError("Preparation failed")
                .With(ex));
            return false;
        }
        return true;
    }

    bool TryForwardRequest()
    {
        try {
            auto state = ERetryState::Retrying;

            auto setState = [&] (ERetryState newState) {
                YT_TLOG_DEBUG("Setting new state")
                    .With("OldState", state)
                    .With("NewState", newState);
                state = newState;
            };

            YT_TLOG_INFO("Starting retry routine")
                .With("DeadInstanceRetryCount", Config_->DeadInstanceRetryCount);

            for (int retryIndex = 0; retryIndex <= Config_->DeadInstanceRetryCount; ++retryIndex) {
                YT_TLOG_DEBUG("Starting new retry")
                    .With("RetryIndex", retryIndex)
                    .With("State", state);
                bool needForceUpdate = false;

                if (state == ERetryState::Retrying && retryIndex > Config_->RetryWithoutUpdateLimit) {
                    YT_TLOG_DEBUG("Forcing update due to long retrying");
                    needForceUpdate = true;
                } else if (state == ERetryState::FailedToPickInstance) {
                    YT_TLOG_DEBUG("Forcing update due to instance pick failure");
                    // If we did not find any instances on previous step, we need to do force update right now.
                    needForceUpdate = true;
                }

                if (needForceUpdate) {
                    setState(ERetryState::ForceUpdated);
                }

                YT_TLOG_DEBUG("Picking instance")
                    .With("RetryIndex", retryIndex);
                if (!TryPickInstance(needForceUpdate)) {
                    YT_TLOG_DEBUG("Failed to pick instance")
                        .With("State", state);
                    // There is no chance to invoke the request if we can not pick an instance even after deleting from cache.
                    if (state == ERetryState::CacheInvalidated) {
                        YT_TLOG_DEBUG("Stopping retrying due to failure after cache invalidation");
                        break;
                    }
                    // Cache may be not relevant if we can not pick an instance after discovery force update.
                    if (state == ERetryState::ForceUpdated) {
                        // We may have banned all instances because of network problems or we have resolved CliqueId incorrectly
                        // (possibly due to clique restart under same alias), and cached discovery is not relevant any more.
                        YT_TLOG_DEBUG("Failed to pick instance after force update, invalidating cache entry");
                        RemoveCliqueFromCache();
                        setState(ERetryState::CacheInvalidated);
                    } else {
                        YT_TLOG_DEBUG("Failed to pick instance")
                            .With("RetryIndex", retryIndex);
                        setState(ERetryState::FailedToPickInstance);
                    }

                    continue;
                }

                YT_TLOG_DEBUG("Pick successful, issuing proxied request")
                    .With("RetryIndex", retryIndex);

                if (TryIssueProxiedRequest(retryIndex)) {
                    YT_TLOG_DEBUG("Successfully proxied request")
                        .With("RetryIndex", retryIndex);
                    setState(ERetryState::Success);
                    break;
                } else {
                    YT_TLOG_DEBUG("Failed to proxy request")
                        .With("RetryIndex", retryIndex)
                        .With("State", state);
                }
            }

            YT_TLOG_DEBUG("Finished retrying")
                .With("State", state);

            if (state != ERetryState::Success) {
                ReplyWithAllOccurredErrors(TError("Request failed"));
                return false;
            }
        } catch (const std::exception& ex) {
            ReplyWithError(EStatusCode::InternalServerError, TError("Failed to forward request")
                .With(ex));
        }

        return true;
    }

    bool TryForwardProxiedResponse()
    {
        YT_TLOG_DEBUG("Getting proxied status code");
        auto statusCode = ProxiedResponse_->GetStatusCode();
        Response_->SetStatus(statusCode);
        YT_TLOG_DEBUG("Received status code, getting proxied headers")
            .With("StatusCode", statusCode);
        Response_->GetHeaders()->MergeFrom(ProxiedResponse_->GetHeaders());
        YT_TLOG_DEBUG("Received headers, forwarding proxied response");
        PipeInputToOutput(ProxiedResponse_, Response_);

        YT_PROFILE_TIMING("/clickhouse_proxy/query_time/forward_proxied_response") {
            if (auto error = WaitFor(Response_->Close()); !error.IsOK()) {
                YT_TLOG_DEBUG("Failed to forward proxied response")
                    .With(error);
                // The connection could be already closed, so we can not reply with error.
                // But we save the error for a proper ClickHouseStructuredLog's entry anyway.
                ResponseError_ = std::move(error);
                return false;
            }
        }

        YT_TLOG_DEBUG("Proxied response forwarded");
        return true;
    }

    TErrorOr<TUserAndToken> ParseUserAndTokenFromHeaders() const
    {
        TErrorOr<TUserAndToken> result = TUserAndToken();

        const auto& headers = Request_->GetHeaders();

        const auto* authorization = headers->Find("Authorization");
        const auto* xClickHouseKey = headers->Find("X-ClickHouse-Key");
        const auto* xClickHouseUser = headers->Find("X-ClickHouse-User");

        auto hasHeader = [](const std::string* headerValue) -> bool {
            return headerValue && !headerValue->empty();
        };

        if (hasHeader(authorization)) {
            result = ParseUserAndTokenFromAuthorizationHeader(*authorization);
        } else if (hasHeader(xClickHouseKey) || hasHeader(xClickHouseUser)) {
            result = TUserAndToken{
                xClickHouseUser ? *xClickHouseUser : "",
                xClickHouseKey ? *xClickHouseKey : "",
            };
        } else if (CgiParameters_.Has("user") || CgiParameters_.Has("password")) {
            result = TUserAndToken{CgiParameters_.Get("user"), CgiParameters_.Get("password")};
        }

        if (result.IsOK()) {
            YT_TLOG_DEBUG("Authorization data fetched")
                .With("User", result.Value().User);
        } else {
            YT_TLOG_DEBUG("Failed to fetch authorization data")
                .With(result);
        }

        return result;
    }

    struct TCliqueAliasAndJobCookie
    {
        std::string CliqueAlias;
        std::optional<size_t> JobCookie;
    };

    TErrorOr<TCliqueAliasAndJobCookie> ParseCliqueAliasAndInstanceCookie(std::string cliqueAliasAndInstanceCookie) const
    {
        TCliqueAliasAndJobCookie result;

        if (cliqueAliasAndInstanceCookie.contains("@")) {
            auto separatorIndex = cliqueAliasAndInstanceCookie.find_last_of("@");

            auto jobCookieString = cliqueAliasAndInstanceCookie.substr(
                separatorIndex + 1,
                cliqueAliasAndInstanceCookie.size() - separatorIndex - 1);
            size_t jobCookie = 0;

            if (!TryIntFromString<10>(jobCookieString, jobCookie)) {
                return TError("Error while parsing instance cookie %Qv", jobCookieString);
            }

            result = TCliqueAliasAndJobCookie{cliqueAliasAndInstanceCookie.substr(0, separatorIndex), jobCookie};
            YT_TLOG_DEBUG("Found instance job cookie")
                .With("JobCookie", jobCookie);
        } else {
            result = TCliqueAliasAndJobCookie{std::move(cliqueAliasAndInstanceCookie)};
        }

        if (result.CliqueAlias.starts_with("*")) {
            result.CliqueAlias.erase(0, 1);
        }

        return result;
    }

    bool TryGetAuthorizationAndCliqueSpecification()
    {
        try {
            auto userAndToken = ParseUserAndTokenFromHeaders();
            if (!userAndToken.IsOK()) {
                ReplyWithError(EStatusCode::Unauthorized, std::move(userAndToken));
                return false;
            }

            auto [user, token] = std::move(userAndToken.Value());

            if (token.empty()) {
                if (const auto* user = Request_->GetHeaders()->Find("X-Yt-User")) {
                    if (Config_->IgnoreMissingCredentials) {
                        User_ = *user;
                    }
                }
            }

            // In the legacy version an empty token disallows GET-requests.
            AllowGetRequests_ = !IsLegacyQueryHandler_ || !token.empty();

            // Get clique alias and job cookie.
            std::string cliqueAliasAndInstanceCookiePacked;

            if (CgiParameters_.Has("chyt.clique_alias")) { // first-priority header
                cliqueAliasAndInstanceCookiePacked = CgiParameters_.Get("chyt.clique_alias");
            } else {
                cliqueAliasAndInstanceCookiePacked = IsLegacyQueryHandler_
                    ? std::string(CgiParameters_.Get("database"))
                    : user;
            }

            auto cliqueAliasAndInstanceCookie = ParseCliqueAliasAndInstanceCookie(std::move(cliqueAliasAndInstanceCookiePacked));
            if (!cliqueAliasAndInstanceCookie.IsOK()) {
                ReplyWithError(EStatusCode::BadRequest, std::move(cliqueAliasAndInstanceCookie));
                return false;
            }
            auto [cliqueAlias, jobCookie] = std::move(cliqueAliasAndInstanceCookie.Value());

            if (cliqueAlias.empty()) {
                ReplyWithError(
                    EStatusCode::BadRequest,
                    TError("Clique alias should be specified using 'chyt.clique_alias' url parameter or via 'user' authorization field"));
                return false;
            }

            Token_ = std::move(token);
            CliqueAlias_ = std::move(cliqueAlias);
            JobCookie_ = jobCookie;

            YT_TLOG_DEBUG("Clique is defined by alias")
                .With("CliqueAlias", CliqueAlias_);

            return true;
        } catch (const std::exception& ex) {
            ReplyWithError(
                EStatusCode::BadRequest,
                TError("Error while fetching authorization and clique specification data")
                    .With(ex));
            return false;
        }
    }

    bool TryCheckMethod()
    {
        if (Request_->GetMethod() == EMethod::Post) {
            return true;
        }
        if (AllowGetRequests_ && Request_->GetMethod() == EMethod::Get) {
            return true;
        }
        Response_->SetStatus(EStatusCode::MethodNotAllowed);
        Response_->GetHeaders()->Set("Allow", "POST");
        ReplyWithError(
            EStatusCode::MethodNotAllowed,
            TError("Only POST method is allowed with your type of Authorization"));
        return false;
    }

    bool TryAuthenticate()
    {
        if (Config_->IgnoreMissingCredentials) {
            if (User_.empty()) {
                if (!Token_.empty() && Bootstrap_->GetConfig()->ClickHouse->PopulateUserWithToken) {
                    YT_TLOG_DEBUG("Authentication is disabled and user is specified via token's value");
                    User_ = Token_;
                } else {
                    YT_TLOG_DEBUG("Authentication is disabled and user was not specified; assuming root");
                    User_ = "root";
                }
            } else {
                YT_TLOG_DEBUG("Authentication is disabled and user is specified via X-Yt-User header")
                    .With("User", User_);
            }
            return true;
        }

        try {
            YT_PROFILE_TIMING("/clickhouse_proxy/query_time/authenticate") {
                if (Token_.empty()) {
                    User_ = Bootstrap_->GetHttpAuthenticator()->Authenticate(Request_)
                        .ValueOrThrow()
                        .Result.Login;
                } else {
                    NAuth::TTokenCredentials credentials;
                    credentials.Token = Token_;

                    auto authenticator = Bootstrap_->GetHttpAuthenticator()->GetTokenAuthenticatorOrThrow(Request_->GetPort());
                    User_ = WaitFor(authenticator->Authenticate(credentials))
                        .ValueOrThrow()
                        .Login;
                }
            }
            YT_TLOG_DEBUG("User authenticated")
                .With("User", User_);
            return true;
        } catch (const std::exception& ex) {
            ReplyWithError(
                EStatusCode::Unauthorized,
                TError("Authentication failed")
                    .With(ex));
            return false;
        }
    }

    std::string GetOperationAlias() const
    {
        return "*" + *CliqueAlias_;
    }

    std::string GetDiscoveryGroupId() const
    {
        return "/chyt/" + *CliqueAlias_;
    }

    IDiscoveryPtr TryCreateDiscovery()
    {
        if (!Bootstrap_->GetNativeConnection()->GetConfig()->DiscoveryConnection) {
            YT_TLOG_DEBUG("Skipping discovery v2 because of missing discovery connection config")
                .With("ClusterConnection", ConvertToYsonString(Bootstrap_->GetNativeConnection()->GetConfig(), EYsonFormat::Text).ToString());
            THROW_ERROR_EXCEPTION("Discovery connection config is missing");
        }

        auto config = New<TDiscoveryConfig>();
        config->GroupId = GetDiscoveryGroupId();
        config->ReadQuorum = 1;
        config->WriteQuorum = 1;
        config->BanTimeout = Bootstrap_->GetConfig()->ClickHouse->DiscoveryCache->UnavailableInstanceBanTimeout;

        auto discovery = NClickHouseServer::CreateDiscoveryFromNativeConnection(
            std::move(config),
            Bootstrap_->GetNativeConnection(),
            Bootstrap_->GetNativeConnection()->GetChannelFactory(),
            ControlInvoker_,
            DiscoveryAttributes_,
            Logger);
        auto discoveryFuture = discovery->UpdateList().Apply(BIND([discovery = std::move(discovery)] { return discovery; }));

        auto valueOrError = WaitFor(discoveryFuture);
        if (!valueOrError.IsOK()) {
            THROW_ERROR_EXCEPTION("Clique discovery is not found")
                .With(valueOrError);
        }

        return valueOrError.Value();
    }

    bool TryFindDiscovery()
    {
        if (Discovery_) {
            YT_TLOG_DEBUG("Discovery is already ready");
            return true;
        }

        YT_TLOG_DEBUG("Getting discovery");

        try {
            auto cookie = DiscoveryCache_->BeginInsert(OperationId_);
            if (cookie.IsActive()) {
                YT_TLOG_DEBUG("Clique cache missed")
                    .With("Clique", CliqueAlias_);

                auto discovery = TryCreateDiscovery();

                cookie.EndInsert(New<TCachedDiscovery>(
                    OperationId_,
                    std::move(discovery)));

                YT_TLOG_DEBUG("New discovery inserted to the cache")
                    .With("Clique", CliqueAlias_);
            }

            YT_PROFILE_TIMING("/clickhouse_proxy/query_time/find_discovery") {
                Discovery_ = WaitFor(cookie.GetValue())
                    .ValueOrThrow();
            }

            YT_TLOG_DEBUG("Discovery is ready");
        } catch (const std::exception& ex) {
            PushError(TError("Failed to create discovery")
                .With(ex));
            return false;
        }

        return true;
    }

    bool TryDiscoverInstances(bool forceUpdate)
    {
        YT_TLOG_DEBUG("Discovering instances")
            .With("ForceUpdate", forceUpdate);

        try {
            if (!TryFindDiscovery()) {
                YT_TLOG_DEBUG("Failed to discover instances due to missing discovery");
                return false;
            }

            YT_TLOG_DEBUG("Updating discovery")
                .With("AgeThreshold", Bootstrap_->GetConfig()->ClickHouse->DiscoveryCache->SoftAgeThreshold);
            YT_UNUSED_FUTURE(Discovery_->Value()->UpdateList(Bootstrap_->GetConfig()->ClickHouse->DiscoveryCache->SoftAgeThreshold));
            auto updatedFuture = Discovery_->Value()->UpdateList(
                forceUpdate ? Config_->ForceDiscoveryUpdateAgeThreshold : Bootstrap_->GetConfig()->ClickHouse->DiscoveryCache->HardAgeThreshold);
            if (!updatedFuture.IsSet()) {
                YT_TLOG_DEBUG("Waiting for discovery");
                ForceUpdateCounter_.Increment();
                YT_PROFILE_TIMING("/clickhouse_proxy/query_time/discovery_force_update") {
                    WaitFor(updatedFuture)
                        .ThrowOnError();
                }
                YT_TLOG_DEBUG("Discovery updated");
            }

            auto instances = Discovery_->Value()->List();
            instances = FilterInstancesByIncarnation(instances);

            YT_TLOG_DEBUG("Instances discovered")
                .With("Count", instances.size());
            if (instances.empty()) {
                PushError(TError("Clique %v has no running instances", CliqueAlias_));
                return false;
            }

            Instances_ = instances;
            return true;
        } catch (const std::exception& ex) {
            PushError(TError("Failed to discover instances")
                .With(ex));
            return false;
        }
    }

    TYsonString GetOperationYson()
    {
        auto getOperationYsonFromCache = [&]() {
            // Operation-cache wants alias to start with asterisk
            return WaitFor(OperationCache_->Get(GetOperationAlias())).ValueOrThrow();
        };

        try {
            return getOperationYsonFromCache();
        } catch(const std::exception& ex) {
            YT_TLOG_DEBUG("Failed to get operation yson from old operation cache, therefore invalidate cache and retry")
                .With(ex);
            OperationCache_->InvalidateActive(GetOperationAlias());
            return getOperationYsonFromCache();
        }
    }

    bool TryGetOperation()
    {
        auto operationId = Handler_->GetOperationId(*CliqueAlias_);
        if (operationId) {
            OperationId_ = operationId;
            YT_TLOG_DEBUG("Operation resolved from strawberry nodes")
                .With("OperationAlias", GetOperationAlias())
                .With("OperationId", OperationId_);
            return true;
        }

        YT_TLOG_DEBUG("Clique information in Cypress is malformed, operation id is missing")
            .With("Clique", CliqueAlias_);

        YT_TLOG_DEBUG("Fetching operation from scheduler")
            .With("Clique", CliqueAlias_);

        try {
            auto operationYson = GetOperationYson();

            auto operationNode = ConvertTo<IMapNodePtr>(operationYson);

            OperationId_ = operationNode->GetChildValueOrThrow<TOperationId>("id");
            YT_TLOG_DEBUG("Operation id resolved")
                .With("OperationAlias", GetOperationAlias())
                .With("OperationId", OperationId_);

            if (auto state = operationNode->GetChildValueOrThrow<EOperationState>("state"); state != EOperationState::Running) {
                ReplyWithError(
                    EStatusCode::BadRequest,
                    TError("Clique %v is not running; actual state = %lv", CliqueAlias_, state)
                        .With("operation_id", OperationId_));
                return false;
            }

            if (operationNode->GetChildValueOrThrow<bool>("suspended")) {
                ReplyWithError(
                    EStatusCode::BadRequest,
                    TError("Clique %v is suspended; resume it to make queries", CliqueAlias_));
                return false;
            }

            OperationAcl_ = ConvertToYsonString(operationNode
                ->GetChildOrThrow("runtime_parameters")
                ->AsMap()
                ->GetChildOrThrow("acl"),
                EYsonFormat::Text);

            YT_TLOG_DEBUG("Operation ACL resolved")
                .With("OperationAlias", GetOperationAlias())
                .With("OperationId", OperationId_)
                .With("OperationAcl", OperationAcl_);

            return true;
        } catch (const std::exception& ex) {
            ReplyWithError(
                EStatusCode::BadRequest,
                TError("Invalid clique specification")
                    .With(ex));
            return false;
        }
    }

    bool TryAuthorize()
    {
        auto error = WaitFor(
            PermissionCache_->Get(TPermissionKey{
                .Path = Format("//sys/access_control_object_namespaces/chyt/%v/principal", ToYPathLiteral(*CliqueAlias_)),
                .User = User_,
                .Permission = EPermission::Use,
            }));

        if (!error.IsOK()) {
            if (error.FindMatching(NSecurityClient::EErrorCode::AuthorizationError)) {
                auto replyError = TError("User %Qv has no access to clique %Qv",
                    User_,
                    CliqueAlias_)
                    .With(error);
                if (OperationAcl_) {
                    replyError.Add("operation_acl", OperationAcl_);
                }
                ReplyWithError(EStatusCode::Forbidden, replyError);
            } else {
                ReplyWithError(
                    EStatusCode::BadRequest,
                    TError("Failed to authorize user %Qv to clique %Qv",
                        User_,
                        CliqueAlias_)
                        .With(error));
            }
            return false;
        }
        return true;
    }

    TInstanceMap::const_iterator TryPickInstanceByJobCookie(size_t jobCookie) const
    {
        YT_TLOG_DEBUG("Pick instance by job cookie")
            .With("JobCookie", jobCookie);
        auto result = std::find_if(
            Instances_.cbegin(), Instances_.cend(),
            [&](const auto& instance) {
                return jobCookie == instance.second->template Get<size_t>("job_cookie");
            });

        if (result == Instances_.cend()) {
            YT_TLOG_DEBUG("No instance with given job cookie")
                .With("JobCookie", *JobCookie_);
        }

        return result;
    }

    TInstanceMap::const_iterator PickInstanceSticky(size_t stickyHash, int stickyGroupSize) const
    {
        YT_VERIFY(stickyGroupSize > 0);

        YT_TLOG_DEBUG("Pick an instance using sticky strategy")
            .With("StickyHash", stickyHash)
            .With("StickyGroupSize", stickyGroupSize);

        // Each instance is given a numeric score to compare by.
        auto instanceScore = [&](const auto& instance) -> size_t {
            size_t instanceCookie = instance.second->template Get<size_t>("job_cookie");

            size_t instanceHash = ComputeHash(instanceCookie);
            HashCombine(instanceHash, stickyHash);
            return instanceHash;
        };

        if (stickyGroupSize > ssize(Instances_)) {
            YT_TLOG_DEBUG("Specified sticky group size is greater than a number of instances therefore it is reduced to the maximum value")
                .With("StickyGroupSize", stickyGroupSize)
                .With("NumberOfInstances", Instances_.size());
            stickyGroupSize = ssize(Instances_);
        }

        // Optimizations.
        if (stickyGroupSize == ssize(Instances_)) {
            YT_TLOG_DEBUG("Using random strategy instead of sticky strategy, since query sticky group size has maximum value");
            return PickInstanceRandomly();
        }
        if (stickyGroupSize == 1) {
            return std::max_element(
                Instances_.cbegin(), Instances_.cend(),
                [&](const auto& lhs, const auto& rhs) {
                    return instanceScore(lhs) < instanceScore(rhs);
                });
        }

        // Store all iterators in a vector used as a buffer for std::nth_element.
        std::vector<TInstanceMap::const_iterator> instanceOrder;
        instanceOrder.reserve(Instances_.size());
        for (auto it = Instances_.cbegin(); it != Instances_.cend(); ++it) {
            instanceOrder.push_back(it);
        }

        // Choose top-|stickyGroupSize| instances.
        std::nth_element(
            instanceOrder.begin(), instanceOrder.begin() + stickyGroupSize, instanceOrder.end(),
            [&](auto leftIt, auto rightIt) {
                return instanceScore(*leftIt) < instanceScore(*rightIt);
            }
        );

        // Pick a random one of these top-|stickyGroupSize|.
        return instanceOrder[RandomNumber<size_t>(stickyGroupSize)];
    }

    TInstanceMap::const_iterator PickInstanceBySessionId(const std::string& sessionId) const
    {
        YT_TLOG_DEBUG("Pick instance by session id using sticky strategy")
            .With("SessionId", sessionId);
        return PickInstanceSticky(ComputeHash(sessionId), 1);
    }

    TInstanceMap::const_iterator PickInstanceByQueryHash(size_t queryHash, int stickyGroupSize) const
    {
        YT_TLOG_DEBUG("Pick instance by query hash using sticky strategy")
            .With("QueryHash", queryHash)
            .With("QueryStickyGroupSize", stickyGroupSize);
        return PickInstanceSticky(queryHash, stickyGroupSize);
    }

    TInstanceMap::const_iterator PickInstanceRandomly() const
    {
        YT_TLOG_DEBUG("Pick instance randomly");
        auto instanceIterator = Instances_.cbegin();
        std::advance(instanceIterator, RandomNumber(Instances_.size()));
        return instanceIterator;
    }

    size_t CalculateQueryHash() const
    {
        size_t result = 0;

        if (const auto& query_url = CgiParameters_.Get("query"); query_url != "") {
            HashCombine(result, query_url);
        }

        if (!ProxiedRequestBody_.Empty()) {
            HashCombine(result, ProxiedRequestBody_.ToStringBuf());
        }

        return result;
    }

    TErrorOr<std::optional<int>> GetQueryStickyGroupSize() const
    {
        // There are two sources: url parameters and discovery.

        std::optional<int> result;

        if (CgiParameters_.Has("chyt.query_sticky_group_size")) {
            const auto& stickyGroupSizeString = CgiParameters_.Get("chyt.query_sticky_group_size");
            int tmp;
            if (!TryIntFromString<10>(stickyGroupSizeString, tmp)){
                return TError("Error while parsing sticky group size %Qv", stickyGroupSizeString);
            }
            result = tmp;
        } else {
            YT_VERIFY(!Instances_.empty());
            try {
                // Get parameter from any instance, they all have the same value.
                result = Instances_.cbegin()->second->template Find<std::optional<int>>("query_sticky_group_size");
            } catch (const std::exception& ex) {
                return TError("Failed to parse query sticky group size").With(ex);
            }
        }

        if (result.has_value() && *result <= 0) {
            return TError("Sticky group size should be positive");
        }

        return result;
    }

    bool TryPickInstance(bool forceUpdate)
    {
        YT_TLOG_DEBUG("Trying to pick an instance")
            .With("ForceUpdate", forceUpdate);

        if (!TryDiscoverInstances(forceUpdate)) {
            YT_TLOG_DEBUG("Failed to discover instances");
            return false;
        }

        TInstanceMap::const_iterator pickedInstance;

        auto queryStickyGroupSizeOrError = GetQueryStickyGroupSize();
        if (!queryStickyGroupSizeOrError.IsOK()) {
            ReplyWithError(EStatusCode::BadRequest, queryStickyGroupSizeOrError);
            return false;
        }
        std::optional<int> queryStickyGroupSize = queryStickyGroupSizeOrError.Value();

        if (JobCookie_.has_value()) {
            pickedInstance = TryPickInstanceByJobCookie(*JobCookie_);
            if (pickedInstance == Instances_.cend()) {
                return false;
            }

        } else if (std::string sessionId = CgiParameters_.Get("session_id"); !sessionId.empty()) {
            pickedInstance = PickInstanceBySessionId(sessionId);

        } else if (queryStickyGroupSize.has_value()) {
            pickedInstance = PickInstanceByQueryHash(CalculateQueryHash(), *queryStickyGroupSize);

        } else {
            pickedInstance = PickInstanceRandomly();
        }

        YT_TLOG_DEBUG("Picked instance")
            .With("InstanceId", pickedInstance->first);

        InitializeInstance(pickedInstance->first, pickedInstance->second);
        return true;
    }

    bool TryIssueProxiedRequest(int retryIndex)
    {
        // Save retry count for structured log.
        RetryCount_ = retryIndex;

        YT_TLOG_DEBUG("Querying instance")
            .With("Url", ProxiedRequestUrl_)
            .With("RetryIndex", retryIndex);

        TErrorOr<IResponsePtr> responseOrError;
        YT_PROFILE_TIMING("/clickhouse_proxy/query_time/issue_proxied_request") {
            EMethod forwardedMethod = IsLegacyQueryHandler_
                ? EMethod::Post // In the legacy version all methods transform to POST.
                : Request_->GetMethod();

            auto forwardedQueryResult = HttpClient_->Request(forwardedMethod, ProxiedRequestUrl_, ProxiedRequestBody_, ProxiedRequestHeaders_);
            responseOrError = WaitFor(forwardedQueryResult);
        }

        if (responseOrError.IsOK()) {
            auto response = responseOrError.Value();

            if (response->GetStatusCode() == EStatusCode::MovedPermanently) {
                // Special status code which means that the instance is stopped by signal or clique-id in header isn't correct.
                // It is guaranteed that this instance didn't start to invoke the request, so we can retry it.
                responseOrError = TError("Instance moved, request rejected");
            } else if (!response->GetHeaders()->Find("X-ClickHouse-Server-Display-Name")) {
                // We got the response, but not from clickhouse instance.
                // Probably the instance had died and another service was started at the same host:port.
                // We can safely retry such requests.

                THashSet<std::string> headers;
                for (const auto& [header, value] : response->GetHeaders()->Dump()) {
                    headers.emplace(header);
                }

                auto statusCode = response->GetStatusCode();
                auto statusCodeStr = ToString(static_cast<int>(statusCode)) + " (" + ToString(statusCode)+ ")";

                responseOrError = TError("The requested server is not a clickhouse instance")
                    .With("status_code", statusCodeStr)
                    .With("headers", headers);
            }
        }

        if (responseOrError.IsOK()) {
            ProxiedResponse_ = responseOrError.Value();
            YT_TLOG_DEBUG("Got response from instance")
                .With("StatusCode", ProxiedResponse_->GetStatusCode())
                .With("RetryIndex", retryIndex);
            return true;
        } else {
            RequestErrors_.push_back(responseOrError
                .With("instance_host", InstanceHost_)
                .With("instance_http_port", InstanceHttpPort_)
                .With("proxy_retry_index", retryIndex));
            YT_TLOG_DEBUG("Proxied request failed")
                .With("RetryIndex", retryIndex)
                .With(responseOrError);
            BannedCounter_.Increment();
            Discovery_->Value()->Ban(InstanceId_);
            return false;
        }
    }

    void ReplyWithAllOccurredErrors(TError error)
    {
        ReplyWithError(EStatusCode::InternalServerError, error
            .With(RequestErrors_));
    }

    void InitializeInstance(const std::string& id, const NYTree::IAttributeDictionaryPtr& attributes)
    {
        InstanceId_ = id;
        InstanceHost_ = attributes->Get<std::string>("host");
        auto port = attributes->Get<INodePtr>("http_port");
        InstanceHttpPort_ = (port->GetType() == ENodeType::String ? port->AsString()->GetValue() : ToString(port->GetValue<ui64>()));

        ProxiedRequestUrl_ = Format("http://%v:%v%v?%v",
            InstanceHost_,
            InstanceHttpPort_,
            "/", // ClickHouse implements different endpoints but we use only default one
            CgiParameters_.Print());

        YT_TLOG_DEBUG("Forwarding query to an instance")
            .With("InstanceId", InstanceId_)
            .With("Host", InstanceHost_)
            .With("HttpPort", InstanceHttpPort_)
            .With("ProxiedRequestUrl", ProxiedRequestUrl_);
    }

    void RemoveCliqueFromCache()
    {
        Discovery_.Reset();
        DiscoveryCache_->TryRemove(OperationId_);
        YT_TLOG_DEBUG("Discovery was removed from cache")
            .With("Clique", CliqueAlias_);
    }
};

DEFINE_REFCOUNTED_TYPE(TClickHouseContext)
DECLARE_REFCOUNTED_CLASS(TClickHouseContext)

////////////////////////////////////////////////////////////////////////////////

TClickHouseHandler::TClickHouseHandler(TBootstrap* bootstrap)
    : Bootstrap_(bootstrap)
    , Coordinator_(Bootstrap_->GetCoordinator())
    , Config_(Bootstrap_->GetConfig()->ClickHouse)
    , Client_(Bootstrap_->GetRootClient()->GetConnection()->CreateClient(NApi::TClientOptions::FromUser(ClickHouseUserName)))
    , ControlInvoker_(Bootstrap_->GetControlInvoker())
    , QueryCount_(ClickHouseProxyProfiler().Counter("/query_count"))
    , ForceUpdateCount_(ClickHouseProxyProfiler().Counter("/force_update_count"))
    , BannedCount_(ClickHouseProxyProfiler().Counter("/banned_count"))
    , OperationIdUpdateExecutor_(New<TPeriodicExecutor>(
        ControlInvoker_,
        BIND(&TClickHouseHandler::UpdateOperationIds, MakeWeak(this)),
        Config_->OperationIdUpdatePeriod))
{
    OperationCache_ = New<TOperationCache>(
        Config_->OperationCache,
        THashSet<std::string>{"id", "runtime_parameters", "state", "suspended"},
        Client_,
        ClickHouseProxyProfiler().WithPrefix("/operation_cache"));
    PermissionCache_ = New<TPermissionCache>(
        Config_->PermissionCache,
        Bootstrap_->GetNativeConnection(),
        ClickHouseProxyProfiler().WithPrefix("/permission_cache"));

    DiscoveryCache_ = New<TDiscoveryCache>(Config_->DiscoveryCache, ClickHouseProxyProfiler().WithPrefix("/discovery_cache"));
    auto secretCacheConfig = CloneYsonStruct(Config_->OperationCache);
    secretCacheConfig->ExpireAfterFailedUpdateTime = TDuration::Seconds(1);
    ClusterSecretCache_ = New<TClusterSecretCache>(
        std::move(secretCacheConfig),
        ControlInvoker_,
        Bootstrap_->GetRootClient()->GetConnection()->CreateClient(
            NApi::TClientOptions::FromUser("chyt-http-proxy")),
        Config_->ChytStrawberryPath);
}

TFuture<std::string> TClickHouseHandler::GetClusterSecret(const std::string& alias, TOperationId operationId)
{
    return ClusterSecretCache_->Get({alias, operationId});
}

void TClickHouseHandler::Start()
{
    OperationIdUpdateExecutor_->Start();
}

void TClickHouseHandler::HandleRequest(
    const IRequestPtr& request,
    const IResponseWriterPtr& response)
{
    auto Logger = ClickHouseUnstructuredLogger()
        .WithTag("RequestId", request->GetRequestId());

    if (!Coordinator_->CanHandleHeavyRequests()) {
        // We intentionally read the body of the request and drop it to make sure
        // that client does not block on writing the body.
        request->ReadAll();
        RedirectToDataProxy(request, response, Coordinator_);
        return;
    }

    YT_PROFILE_TIMING("/clickhouse_proxy/total_query_time") {
        QueryCount_.Increment();

        ProcessDebugHeaders(request, response, Coordinator_);

        auto config = Bootstrap_->GetDynamicConfig()->ClickHouse;

        if (!Bootstrap_->GetConfig()->Auth->RequireAuthentication) {
            YT_TLOG_INFO("Authorization is not set up in config, ignoring missing credentials");
            config->IgnoreMissingCredentials = true;
        }

        auto context = New<TClickHouseContext>(
            request,
            response,
            config,
            Bootstrap_,
            OperationCache_,
            PermissionCache_,
            DiscoveryCache_,
            ForceUpdateCount_,
            BannedCount_,
            MakeStrong(this),
            ControlInvoker_,
            Logger);

        auto adjuctQueryCountCallback = BIND(&TClickHouseHandler::AdjustQueryCount, MakeWeak(this), context->GetUser());
        ControlInvoker_->Invoke(BIND(adjuctQueryCountCallback, +1));
        auto queryCountGuard = Finally(BIND(adjuctQueryCountCallback, -1).Via(ControlInvoker_));
        auto structuredLogGuard = Finally([&] {
            context->LogStructuredRequest();
        });

        try {
            context->ProcessRequest();
        } catch (const std::exception& ex) {
            YT_TLOG_INFO("Request failed with unexpected error")
                .With(ex);
        }
    }
}

void TClickHouseHandler::AdjustQueryCount(const std::string& user, int delta)
{
    YT_ASSERT_INVOKER_AFFINITY(ControlInvoker_);

    auto entry = UserToRunningQueryCount_.FindOrInsert(user, [&] {
        auto gauge = ClickHouseProxyProfiler()
            .WithSparse()
            .WithTag("user", user)
            .Gauge("/running_query_count");
        return std::pair(0, gauge);
    }).first;

    entry->first += delta;
    entry->second.Update(entry->first);
}

void TClickHouseHandler::UpdateOperationIds()
{
    auto Logger = ClickHouseUnstructuredLogger();
    THashMap<std::string, TOperationId> aliasToOperationId;
    try {
        TListNodeOptions options;
        options.ReadFrom = Bootstrap_->GetConfig()->ClickHouse->ReadOperationIdsFrom;
        options.Attributes = {"strawberry_persistent_state"};
        auto listResult = WaitFor(Client_->ListNode(Config_->ChytStrawberryPath, options))
            .ValueOrThrow();
        auto strawberryNodes = ConvertTo<std::vector<IStringNodePtr>>(listResult);
        for (const auto& node : strawberryNodes) {
            auto alias = node->GetValue();
            try {
                auto strawberryPersistentState = node->Attributes()
                    .Get<IMapNodePtr>("strawberry_persistent_state");
                auto ytOperationState = strawberryPersistentState->GetChildValueOrThrow<EOperationState>("yt_operation_state");
                if (!IsOperationFinished(ytOperationState)) {
                    auto operationId = strawberryPersistentState->GetChildValueOrThrow<TOperationId>("yt_operation_id");
                    aliasToOperationId[alias] = operationId;
                }
            } catch (const std::exception& ex) {
                YT_TLOG_DEBUG("Cannot extract operation id from strawberry node")
                    .With("Clique", alias)
                    .With(ex);
                continue;
            }
        }
    } catch (const std::exception& ex) {
        // Non-throwing method for periodic executor.
        YT_TLOG_DEBUG("Cannot update operation information map")
            .With(ex);
    }

    if (!aliasToOperationId.empty()) {
        auto guard = WriterGuard(OperationIdLock_);
        AliasToOperationId_.swap(aliasToOperationId);
    }

    AliasToOperationIdInitialized_ = true;
}

TOperationId TClickHouseHandler::GetOperationId(const std::string& alias) const
{
    if (!AliasToOperationIdInitialized_) {
        auto future = OperationIdUpdateExecutor_->GetExecutedEvent();
        OperationIdUpdateExecutor_->ScheduleOutOfBand();
        WaitForFast(future).ThrowOnError();
    }

    auto guard = ReaderGuard(OperationIdLock_);
    auto it = AliasToOperationId_.find(alias);
    return (it != AliasToOperationId_.end()) ? it->second : TOperationId();
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NHttpProxy::NClickHouse
