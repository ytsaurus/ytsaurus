#include "http_handler.h"

#include "host.h"
#include "query_context.h"

#include <yt/yt/library/re2/re2.h>

#include <yt/yt/core/crypto/crypto.h>

#include <Access/AccessControl.h>
#include <Access/User.h>

#include <Common/Exception.h>

#include <IO/Operators.h>

#include <Server/HTTPHandler.h>
#include <Server/NotFoundHandler.h>
#include <Server/StaticRequestHandler.h>

#include <base/getFQDNOrHostName.h>

#include <DBPoco/Util/LayeredConfiguration.h>

#include <DBPoco/URI.h>
#include <DBPoco/String.h>

#include <algorithm>

#include <util/string/cast.h>

namespace NYT::NClickHouseServer {

using namespace NTracing;
using namespace NLogging;

////////////////////////////////////////////////////////////////////////////////

namespace {

void DrainRequestBody(DB::HTTPServerRequest* request, DB::HTTPServerResponse* response)
{
    const auto& Logger = ClickHouseYtLogger;

    if (!request->getChunkedTransferEncoding() && !request->hasContentLength()) {
        return;
    }

    // Closing with an unread body can make the peer see an RST instead of this response.
    try {
        request->getStream().ignoreAll();
    } catch (const std::exception& ex) {
        response->setKeepAlive(false);
        YT_TLOG_WARNING("Failed to drain request body")
            .With(ex);
    }
}

} // namespace

////////////////////////////////////////////////////////////////////////////////

class TMovedPermanentlyRequestHandler
    : public DB::HTTPRequestHandler
{
public:
    TMovedPermanentlyRequestHandler(DB::IServer& server)
        : Server_(server)
    { }

    void handleRequest(
        DB::HTTPServerRequest& request,
        DB::HTTPServerResponse& response,
        const ProfileEvents::Event& /*write_event*/) override
    {
        try {
            DrainRequestBody(&request, &response);

            response.set("X-ClickHouse-Server-Display-Name", Server_.config().getString("display_name", getFQDNOrHostName()));
            response.setStatusAndReason(DB::HTTPResponse::HTTP_MOVED_PERMANENTLY);
            (*response.send()) << "Instance moved or is moving from this address.\n";
        } catch (...) {
            DB::tryLogCurrentException("MovedPermanentlyHandler");
        }
    }

private:
    DB::IServer& Server_;
};

class THttpHandler
    : public DB::DynamicQueryHandler
{
public:
    THttpHandler(THost* host, DB::IServer& server, const DB::HTTPServerRequest& request)
        : DB::DynamicQueryHandler(server, DB::HTTPHandlerConnectionConfig{}, "query")
        , Host_(host)
        , Server_(server)
    {
        TraceContext_ = SetupTraceContext(ClickHouseYtLogger(), request);
        TraceContext_->AddTag("chyt.instance_cookie", Host_->GetInstanceCookie());
        TraceContext_->AddTag("chyt.instance_address", Host_->GetConfig()->Address);

        // By default, trace id coincides with query id. It makes significantly easier to
        // debug singular queries like those which are issued via YQL.
        // If trace id is external (i.e. suggested via traceparent header), we cannot use
        // trace id as a query id as it will result in several queries sharing same query id.
        // So, we form query id as a mix of trace id lower part and a span id.
        if (request.get("traceparent", "").empty()) {
            QueryId_ = TraceContext_->GetTraceId();
        } else {
            // If trace id = 11111111-22222222-33333333-44444444 and span id = 5555555566666666,
            // then query id will be 33333333-44444444-55555555-66666666.
            QueryId_.Parts64[1] = TraceContext_->GetTraceId().Parts64[0];
            QueryId_.Parts64[0] = TraceContext_->GetSpanId();
        }
    }

    void customizeContext(DB::HTTPServerRequest& request, DB::ContextMutablePtr context, DB::ReadBuffer& /*body*/) override
    {
        YT_VERIFY(TraceContext_);

        // For HTTP queries (which are always initial) query id is same as trace id.

        auto queryId = ToString(QueryId_);
        context->setInitialQueryId(queryId);
        context->setCurrentQueryId(queryId);

        std::vector<std::pair<TString, TString>> httpHeaders;
        if (Host_->GetConfig()->EnableHttpHeaderLog) {
            for (const auto& header : request) {
                std::string key(header.first);
                std::transform(key.begin(), key.end(), key.begin(), ::tolower);
                auto blacklist = Host_->GetConfig()->HttpHeaderBlacklist;
                if (!blacklist || !NRe2::TRe2::FullMatch(key, *blacklist)) {
                    httpHeaders.emplace_back(header);
                }
            }
        }

        SetupHostContext(Host_, context, QueryId_, TraceContext_, DataLensRequestId_, YqlOperationId_, nullptr, std::move(httpHeaders));
    }

    void handleRequest(
        DB::HTTPServerRequest& request,
        DB::HTTPServerResponse& response,
        const ProfileEvents::Event& writeEvent) override
    {
        const auto& Logger = ClickHouseYtLogger;

        response.set("X-Yt-Trace-Id", ToString(TraceContext_->GetTraceId()));

        auto replyError = [&] (DBPoco::Net::HTTPResponse::HTTPStatus statusCode, const TError& error) {
            YT_TLOG_INFO("Replying with error")
                .With(error);
            DrainRequestBody(&request, &response);
            // Without this header proxy thinks that the response is not from clickhouse instance.
            response.set("X-ClickHouse-Server-Display-Name", Server_.config().getString("display_name", getFQDNOrHostName()));
            response.setStatusAndReason(statusCode);
            (*response.send()) << ToString(error);
        };
        auto key = request.get("X-ClickHouse-Key", "");
        // Poco's getAll() compares header names case-sensitively.
        auto keyCount = std::count_if(request.begin(), request.end(), [] (const auto& header) {
            return DBPoco::icompare(header.first, "X-ClickHouse-Key") == 0;
        });
        // Credentials must not enter ClientInfo, query logs, or diagnostics.
        request.erase("X-ClickHouse-Key");
        if (keyCount != 1 || key.empty() ||
            !NCrypto::ConstantTimeCompare(Host_->GetClusterSecret(), key))
        {
            replyError(DB::HTTPResponse::HTTP_UNAUTHORIZED, TError("Invalid clique credentials"));
            return;
        }

        auto userName = request.get("X-ClickHouse-User", "");
        const auto& userNameBlacklist = Host_->GetConfig()->UserNameBlacklist;
        const auto& userNameWhitelist = Host_->GetConfig()->UserNameWhitelist;
        if (userName.empty()) {
            replyError(DB::HTTPResponse::HTTP_UNAUTHORIZED, TError("User name should be specified via X-ClickHouse-User header"));
            return;
        } else if (userNameBlacklist && NRe2::TRe2::FullMatch(userName, *userNameBlacklist) &&
                   (!userNameWhitelist || !NRe2::TRe2::FullMatch(userName, *userNameWhitelist))) {
            replyError(DB::HTTPResponse::HTTP_FORBIDDEN, TError("User name %Qv is banned by blacklist regular expression %Qv", userName, userNameBlacklist->pattern()));
            return;
        }

        auto userAgent = request.get("User-Agent", "");
        const auto& userAgentBlacklist = Host_->GetConfig()->UserAgentBlacklist;

        if (userAgentBlacklist.contains(userAgent)) {
            replyError(DB::HTTPResponse::HTTP_FORBIDDEN, TError("User Agent %Qv is banned in clique config by blacklist %Qv", userAgent, userAgentBlacklist));
            return;
        }

        if (TryDiscardQueryDueToSampling(userAgent)) {
            replyError(
                DB::HTTPResponse::HTTP_BAD_REQUEST,
                TError(
                    "Discarding query due to query sampling with rate %v",
                    Host_->GetConfig()->QuerySampling->QuerySamplingRate));
            return;
        }

        DB::HTTPHandler::handleRequest(request, response, writeEvent);
    }

private:
    THost* const Host_;
    DB::IServer& Server_;
    TTraceContextPtr TraceContext_;
    std::optional<TString> DataLensRequestId_;
    TQueryId QueryId_;
    std::optional<TString> YqlOperationId_;

    //! If span is present in query headers, parse it and setup trace context which is its child.
    //! Otherwise, generate our own trace id (aka query id) and maybe generate root trace context
    //! if X-Yt-Sampled = true.
    TTraceContextPtr SetupTraceContext(
        const TLogger& logger,
        const DB::HTTPServerRequest& request)
    {
        const auto& Logger = logger;

        auto maybeDataLensRequestId = request.get("X-Request-Id", "");
        if (maybeDataLensRequestId.starts_with("dl.")) {
            YT_TLOG_INFO("Request contains DataLens request id")
                .With("RequestId", maybeDataLensRequestId);
            DataLensRequestId_ = TString(maybeDataLensRequestId);
        }

        auto maybeYqlOperationId = request.get("X-YQL-Operation-Id", "");
        if (!maybeYqlOperationId.empty()) {
            YT_TLOG_INFO("Request contains YQL operation id")
                .With("OperationId", maybeYqlOperationId);
            YqlOperationId_ = TString(maybeYqlOperationId.substr(0, YqlOperationIdLength));
        }

        TSpanContext parentSpan;
        auto requestTraceId = request.get("X-Yt-Trace-Id", "");
        auto requestSpanId = request.get("X-Yt-Span-Id", "");
        if (!TTraceId::FromString(requestTraceId, &parentSpan.TraceId) ||
            !TryIntFromString<16>(requestSpanId, parentSpan.SpanId))
        {
            parentSpan = TSpanContext{
                .TraceId = TTraceId::Create()
            };
            YT_TLOG_INFO("Parent span context is absent or not parseable, generating our own trace id aka query id")
                .With("RequestTraceId", requestTraceId)
                .With("RequestSpanId", requestSpanId)
                .With("GeneratedTraceId", parentSpan.TraceId);
        } else {
            YT_TLOG_INFO("Parsed parent span context")
                .With("RequestTraceId", requestTraceId)
                .With("RequestSpanId", requestSpanId);
        }

        auto requestSampled = TString(request.get("X-Yt-Sampled", ""));
        if (int intValue; TryIntFromString<10>(requestSampled, intValue) && intValue >= 0 && intValue <= 1) {
            YT_TLOG_INFO("Parsed X-Yt-Sampled")
                .With("RequestSampled", requestSampled);
            parentSpan.Sampled = (intValue == 1);
        } else if (bool boolValue; TryFromString<bool>(requestSampled, boolValue)) {
            YT_TLOG_INFO("Parsed X-Yt-Sampled")
                .With("RequestSampled", requestSampled);
            parentSpan.Sampled = boolValue;
        } else {
            YT_TLOG_INFO("Cannot parse X-Yt-Sampled, assuming false")
                .With("RequestSampled", requestSampled);
            parentSpan.Sampled = false;
        }

        return New<TTraceContext>(parentSpan, "HttpHandler");
    }

    bool TryDiscardQueryDueToSampling(const std::string& userAgent)
    {
        auto querySamplingConfig = Host_->GetConfig()->QuerySampling;
        auto userAgentRegExp = querySamplingConfig->UserAgentRegExp;
        if (userAgentRegExp && NRe2::TRe2::FullMatch(userAgent, *userAgentRegExp)) {
            return THash<TQueryId>()(QueryId_) > querySamplingConfig->QuerySamplingRate * std::numeric_limits<size_t>::max();
        }
        return false;
    }
};

////////////////////////////////////////////////////////////////////////////////

class THttpHandlerFactory
    : public DB::HTTPRequestHandlerFactory
{
public:
    THttpHandlerFactory(THost* host, DB::IServer& server)
        : Host_(host)
        , Server_(server)
    { }

    std::unique_ptr<DB::HTTPRequestHandler> createRequestHandler(const DB::HTTPServerRequest& request) override
    {
        DBPoco::URI uri(request.getURI());

        const auto& Logger = ClickHouseYtLogger;
        YT_TLOG_INFO("HTTP request received")
            .With("Method", request.getMethod())
            .With("URI", uri.toString())
            .With("Address", request.clientAddress().toString())
            .With("UserAgent", request.has("User-Agent") ? request.get("User-Agent") : "none");

        // Light health-checking requests.
        if (request.getMethod() == DB::HTTPServerRequest::HTTP_HEAD ||
            request.getMethod() == DB::HTTPServerRequest::HTTP_GET)
        {
            if (uri == "/" || uri == "/ping") {
                return std::make_unique<DB::StaticRequestHandler>(
                    Server_,
                    "Ok.\n",
                    std::unordered_map<DB::String, DB::String>{});
            }
        }

        auto cliqueId = request.find("X-Clique-Id");
        if (Host_->GetInstanceState() == EInstanceState::Stopped ||
            (cliqueId != request.end() && TString(cliqueId->second) != ToString(Host_->GetConfig()->CliqueId)))
        {
            return std::make_unique<TMovedPermanentlyRequestHandler>(Server_);
        }

        if (request.getMethod() == DB::HTTPServerRequest::HTTP_GET ||
            request.getMethod() == DB::HTTPServerRequest::HTTP_POST)
        {
            if ((uri.getPath() == "/") ||
                (uri.getPath() == "/query")) {
                auto handler = std::make_unique<THttpHandler>(Host_, Server_, request);
                return handler;
            }
        }

        return std::make_unique<DB::NotFoundHandler>(std::vector<std::string>{});
    }

private:
    THost* Host_;
    DB::IServer& Server_;
};

////////////////////////////////////////////////////////////////////////////////

DB::HTTPRequestHandlerFactoryPtr CreateHttpHandlerFactory(THost* host, DB::IServer& server)
{
    return std::make_shared<THttpHandlerFactory>(host, server);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NClickHouseServer
