#include "bootstrap.h"

#include "access_checker.h"
#include "config.h"
#include "coordinator.h"
#include "dynamic_config_manager.h"
#include "api.h"
#include "helpers.h"
#include "http_authenticator.h"
#include "persistent_state.h"
#include "private.h"
#include "solomon_proxy.h"

#include <yt/yt/server/http_proxy/clickhouse/handler.h>
#include <yt/yt/server/http_proxy/profilers.h>

#include <yt/yt/server/lib/admin/admin_service.h>

#include <yt/yt/server/lib/misc/bootstrap.h>

#include <yt/yt/library/disk_manager/hotswap_manager.h>

#include <yt/yt/library/coredumper/public.h>

#include <yt/yt/ytlib/api/native/config.h>
#include <yt/yt/ytlib/api/native/connection.h>
#include <yt/yt/ytlib/api/native/helpers.h>

#include <yt/yt/ytlib/cell_master_client/cell_directory_synchronizer.h>

#include <yt/yt/ytlib/dynamic_table_access_log/access_logger.h>
#include <yt/yt/ytlib/dynamic_table_access_log/config.h>

#include <yt/yt/ytlib/hive/cluster_directory_synchronizer.h>

#include <yt/yt/ytlib/misc/memory_usage_tracker.h>

#include <yt/yt/ytlib/node_tracker_client/node_directory_synchronizer.h>

#include <yt/yt/ytlib/queue_client/registration_manager.h>

#include <yt/yt/library/orchid/orchid_service.h>

#include <yt/yt/library/auth_server/authentication_manager.h>
#include <yt/yt/library/auth_server/config.h>
#include <yt/yt/library/auth_server/cypress_cookie_login.h>
#include <yt/yt/library/auth_server/cypress_cookie_manager.h>
#include <yt/yt/library/auth_server/cypress_login_authenticator.h>
#include <yt/yt/library/auth_server/ldap_authenticator.h>

#include <yt/yt/library/monitoring/http_integration.h>
#include <yt/yt/library/monitoring/monitoring_manager.h>

#include <yt/yt/library/profiling/solomon/proxy.h>
#include <yt/yt/library/profiling/solomon/registry.h>
#include <yt/yt/library/profiling/solomon/exporter.h>

#include <yt/yt/library/program/build_attributes.h>
#include <yt/yt/library/program/helpers.h>

#include <yt/yt/library/fusion/service_locator.h>

#include <yt/yt/library/signature/components/components.h>

#include <yt/yt/client/driver/driver.h>
#include <yt/yt/client/driver/config.h>

#include <yt/yt/client/logging/dynamic_table_log_writer.h>

#include <yt/yt/core/bus/tcp/server.h>

#include <yt/yt/core/concurrency/thread_pool_poller.h>
#include <yt/yt/core/concurrency/thread_pool.h>

#include <yt/yt/core/http/helpers.h>
#include <yt/yt/core/http/server.h>

#include <yt/yt/core/https/config.h>
#include <yt/yt/core/https/server.h>

#include <yt/yt/core/misc/ref_counted_tracker_statistics_producer.h>
#include <yt/yt/core/misc/ref_counted_tracker.h>
#include <yt/yt/core/misc/configurable_singleton_def.h>

#include <yt/yt/core/rpc/dispatcher.h>

#include <yt/yt/core/rpc/bus/server.h>

#include <yt/yt/core/bus/server.h>
#include <yt/yt/core/bus/tcp/config.h>

#include <yt/yt/core/ytree/fluent.h>
#include <yt/yt/core/ytree/virtual.h>
#include <yt/yt/core/ytree/ypath_client.h>

#include <yt/yt/build/build.h>

namespace NYT::NHttpProxy {

using namespace NApi;
using namespace NAuth;
using namespace NConcurrency;
using namespace NDriver;
using namespace NHttp;
using namespace NMonitoring;
using namespace NNative;
using namespace NOrchid;
using namespace NProfiling;
using namespace NSignature;
using namespace NYson;
using namespace NYTree;
using namespace NAdmin;
using namespace NFusion;

////////////////////////////////////////////////////////////////////////////////

constinit const auto Logger = HttpProxyLogger;

////////////////////////////////////////////////////////////////////////////////

namespace {

IThreadPoolPtr CreateHeavyCommandThreadPool(const TProxyBootstrapConfigPtr& config)
{
    if (!config->HeavyCommandThreadPoolSize) {
        return nullptr;
    }

    return CreateThreadPool(*config->HeavyCommandThreadPoolSize, "HeavyCommand");
}

} // namespace

////////////////////////////////////////////////////////////////////////////////

TBootstrap::TBootstrap(
    TProxyBootstrapConfigPtr config,
    INodePtr configNode,
    IServiceLocatorPtr serviceLocator)
    : Config_(std::move(config))
    , ConfigNode_(std::move(configNode))
    , ServiceLocator_(std::move(serviceLocator))
    , Control_(New<TActionQueue>("Control"))
    , Poller_(CreateThreadPoolPoller(Config_->ThreadCount, "Poller"))
    , Acceptor_(CreateThreadPoolPoller(1, "Acceptor"))
    , HeavyCommandThreadPool_(CreateHeavyCommandThreadPool(Config_))
{
    // TODO(gepardo): Pass native authenticator here.
    if (Config_->AbortOnUnrecognizedOptions) {
        AbortOnUnrecognizedOptions(Logger(), Config_);
    } else {
        WarnForUnrecognizedOptions(Logger(), Config_);
    }
}

TBootstrap::~TBootstrap() = default;

void TBootstrap::DoRun()
{
    DoInitialize();
    DoStart();
}

void TBootstrap::DoInitialize()
{
    MonitoringServer_ = NHttp::CreateServer(Config_->CreateMonitoringHttpServerConfig());
    if (auto httpsConfig = Config_->CreateMonitoringHttpsServerConfig()) {
        MonitoringHttpsServer_ = NHttps::CreateServer(httpsConfig, /*pollerThreadCount*/ 1);
    }

    IMapNodePtr orchidRoot;
    NMonitoring::Initialize(
        MonitoringServer_,
        MonitoringHttpsServer_,
        ServiceLocator_->GetServiceOrThrow<NProfiling::TSolomonExporterPtr>(),
        &MonitoringManager_,
        &orchidRoot);

    SetBuildAttributes(
        orchidRoot,
        "http_proxy");

    AccessLogger_ = NDynamicTableAccessLog::CreateAccessLogger(New<NDynamicTableAccessLog::TAccessLoggerConfig>());

    NNative::TConnectionOptions connectionOptions;
    connectionOptions.RetryRequestQueueSizeLimitExceeded = Config_->RetryRequestQueueSizeLimitExceeded;
    connectionOptions.CreateQueueConsumerRegistrationManager = true;
    connectionOptions.AccessLogger = AccessLogger_;

    MemoryUsageTracker_ = CreateNodeMemoryTracker(
        Config_->MemoryLimits->Total.value_or(std::numeric_limits<i64>::max()),
        New<TNodeMemoryTrackerConfig>(),
        /*limits*/ {},
        Logger(),
        HttpProxyProfiler().WithPrefix("/memory_usage"),
        GetControlInvoker());

    Connection_ = CreateConnection(
        Config_->ClusterConnection,
        connectionOptions,
        /*clusterDirectoryOverride*/ {},
        MemoryUsageTracker_);

    SetupClusterConnectionDynamicConfigUpdate(
        Connection_,
        Config_->ClusterConnectionDynamicConfigPolicy,
        ConfigNode_->AsMap()->GetChildOrThrow("cluster_connection"),
        Logger());

    Connection_->GetClusterDirectorySynchronizer()->Start();
    Connection_->GetNodeDirectorySynchronizer()->Start();
    Connection_->GetQueueConsumerRegistrationManagerOrThrow()->StartSync();
    Connection_->GetMasterCellDirectorySynchronizer()->Start();
    SetupClients();

    Coordinator_ = New<TCoordinator>(Config_, this);

    auto setGlobalRoleTag = [] (const std::string& role) {
        TSolomonRegistry::Get()->SetDynamicTags({TTag{"proxy_role", role}});
    };
    setGlobalRoleTag(Coordinator_->GetSelfEntry()->Role);
    Coordinator_->SubscribeOnSelfRoleChanged(BIND_NO_PROPAGATE(setGlobalRoleTag));

    DynamicConfigManager_ = CreateDynamicConfigManager(this);
    DynamicConfigManager_->SubscribeBeforeConfigChanged(BIND_NO_PROPAGATE(&TBootstrap::OnDynamicConfigChanged, MakeWeak(this)));

    if (Config_->ExposeConfigInOrchid) {
        SetNodeByYPath(
            orchidRoot,
            "/config",
            CreateVirtualNode(HideCsrfSecret(ConfigNode_)));
        SetNodeByYPath(
            orchidRoot,
            "/dynamic_config_manager",
            CreateVirtualNode(DynamicConfigManager_->GetOrchidService()));
        SetNodeByYPath(
            orchidRoot,
            "/cluster_connection",
            CreateVirtualNode(Connection_->GetOrchidService()));
    }
    if (auto hotswapManager = ServiceLocator_->FindService<NDiskManager::IHotswapManagerPtr>()) {
        SetNodeByYPath(
            orchidRoot,
            "/disk_monitoring",
            CreateVirtualNode(hotswapManager->GetOrchidService()));
    }

    Config_->BusServer->Port = Config_->RpcPort;
    BusServer_ = CreateBusServer(Config_->BusServer);
    RpcServer_ = NRpc::NBus::CreateBusServer(BusServer_);

    RpcServer_->RegisterService(CreateOrchidService(
        orchidRoot,
        GetControlInvoker(),
        /*authenticator*/ nullptr));

    RpcServer_->RegisterService(CreateAdminService(
        GetControlInvoker(),
        ServiceLocator_->FindService<NCoreDump::ICoreDumperPtr>(),
        /*authenticator*/ nullptr));

    HostsHandler_ = New<THostsHandler>(Coordinator_);
    ClusterConnectionHandler_ = New<TClusterConnectionHandler>(RootClient_);
    PingHandler_ = New<TPingHandler>(Coordinator_);
    DiscoverVersionsHandler_ = New<TDiscoverVersionsHandler>(
        RootClient_,
        TComponentDiscoveryOptions{.ProxyDeathAgeCallback = BIND(&TCoordinator::GetDeathAge, Coordinator_)});

    SolomonProxy_ = CreateSolomonProxy(
        Config_->SolomonProxy,
        TComponentDiscoveryOptions{.ProxyDeathAgeCallback = BIND(&TCoordinator::GetDeathAge, Coordinator_)},
        RootClient_,
        Poller_);

    ClickHouseHandler_ = New<NClickHouse::TClickHouseHandler>(this);
    ClickHouseHandler_->Start();

    AccessChecker_ = CreateAccessChecker(this);
    auto ownerId = TOwnerId(Coordinator_->GetSelfEntry()->Endpoint);
    SignatureComponents_ = New<TSignatureComponents>(
        Config_->SignatureComponents,
        std::move(ownerId),
        Connection_,
        GetControlInvoker());
    Connection_->SetSignatureGenerator(SignatureComponents_->GetSignatureGenerator());

    IInvokerPtr heavyCommandInvoker;
    if (HeavyCommandThreadPool_) {
        heavyCommandInvoker = HeavyCommandThreadPool_->GetInvoker();
        YT_TLOG_INFO("Heavy command thread pool enabled")
            .With("ThreadCount", HeavyCommandThreadPool_->GetThreadCount());
    }

    auto driverV3Config = CloneYsonStruct(Config_->Driver);
    driverV3Config->ApiVersion = ApiVersion3;
    DriverV3_ = CreateDriver(
        Connection_,
        driverV3Config,
        SignatureComponents_->GetSignatureValidator(),
        heavyCommandInvoker);

    auto driverV4Config = CloneYsonStruct(Config_->Driver);
    driverV4Config->ApiVersion = ApiVersion4;
    DriverV4_ = CreateDriver(
        Connection_,
        driverV4Config,
        SignatureComponents_->GetSignatureValidator(),
        heavyCommandInvoker);

    AuthenticationManager_ = CreateAuthenticationManager(
        Config_->Auth,
        Poller_,
        RootClient_);

    if (Config_->Auth->CypressCookieManager) {
        std::vector<NAuth::ILoginAuthenticatorPtr> authenticators;
        if (Config_->Auth->LdapService) {
            authenticators.push_back(NAuth::CreateLdapLoginAuthenticator(
                Config_->Auth->LdapService,
                NRpc::TDispatcher::Get()->GetHeavyInvoker()));
        }
        if (Config_->Auth->CypressPasswordAuthenticator->Enabled) {
            authenticators.push_back(NAuth::CreateCypressLoginAuthenticator(RootClient_));
        }
        CypressCookieLoginHandler_ = CreateCypressCookieLoginHandler(
            Config_->Auth->CypressCookieManager->CookieGenerator,
            RootClient_,
            AuthenticationManager_->GetCypressCookieManager()->GetCookieStore(),
            std::move(authenticators));
    }

    auto httpAuthenticator = New<THttpAuthenticator>(
        this,
        Config_->Auth,
        AuthenticationManager_);
    THashMap<int, THttpAuthenticatorPtr> authenticators{{Config_->HttpServer->Port, httpAuthenticator}};

    if (Config_->HttpsServer) {
        authenticators[Config_->HttpsServer->Port] = httpAuthenticator;
    }

    THttpAuthenticatorPtr tvmOnlyAuthenticator = nullptr;
    if (Config_->TvmOnlyAuth) {
        TvmOnlyAuthenticationManager_ = CreateAuthenticationManager(
            Config_->TvmOnlyAuth,
            Poller_,
            RootClient_);
        tvmOnlyAuthenticator = New<THttpAuthenticator>(
            this,
            Config_->TvmOnlyAuth,
            TvmOnlyAuthenticationManager_);
    }

    if (Config_->TvmOnlyHttpServer) {
        authenticators[Config_->TvmOnlyHttpServer->Port] = tvmOnlyAuthenticator;
    }

    if (Config_->TvmOnlyHttpsServer) {
        authenticators[Config_->TvmOnlyHttpsServer->Port] = tvmOnlyAuthenticator;
    }

    if (Config_->ChytHttpServer) {
        authenticators[Config_->ChytHttpServer->Port] = httpAuthenticator;
    }

    if (Config_->ChytHttpsServer) {
        authenticators[Config_->ChytHttpsServer->Port] = httpAuthenticator;
    }

    HttpAuthenticator_ = New<TCompositeHttpAuthenticator>(authenticators);

    Api_ = New<TApi>(this);
    Config_->HttpServer->ServerName = "HttpApi";
    ApiHttpServer_ = NHttp::CreateServer(
        Config_->HttpServer,
        Poller_,
        Acceptor_);
    RegisterRoutes(ApiHttpServer_);

    if (Config_->HttpsServer) {
        Config_->HttpsServer->ServerName = "HttpsApi";
        ApiHttpsServer_ = NHttps::CreateServer(
            Config_->HttpsServer,
            Poller_,
            Acceptor_,
            GetControlInvoker(),
            NCrypto::TCertProfiler{
                .Profiler = HttpProxyProfiler().WithPrefix("/https_server"),
                .Invoker = GetControlInvoker()
            });
        RegisterRoutes(ApiHttpsServer_);
    }

    if (Config_->TvmOnlyHttpServer) {
        Config_->TvmOnlyHttpServer->ServerName = "TvmOnlyHttpApi";
        TvmOnlyApiHttpServer_ = NHttp::CreateServer(
            Config_->TvmOnlyHttpServer,
            Poller_,
            Acceptor_);
        RegisterRoutes(TvmOnlyApiHttpServer_);
    }

    if (Config_->TvmOnlyHttpsServer) {
        Config_->TvmOnlyHttpsServer->ServerName = "TvmOnlyHttpsApi";
        TvmOnlyApiHttpsServer_ = NHttps::CreateServer(
            Config_->TvmOnlyHttpsServer,
            Poller_,
            Acceptor_,
            GetControlInvoker());
        RegisterRoutes(TvmOnlyApiHttpsServer_);
    }

    if (Config_->ChytHttpServer) {
        Config_->ChytHttpServer->ServerName = "ChytHttpApi";
        ChytApiHttpServer_ = NHttp::CreateServer(Config_->ChytHttpServer, Poller_, Acceptor_);
        // Single handler.
        ChytApiHttpServer_->AddHandler("/", AllowCors(ClickHouseHandler_));
    }

    if (Config_->ChytHttpsServer) {
        Config_->ChytHttpsServer->ServerName = "ChytHttpsApi";
        ChytApiHttpsServer_ = NHttps::CreateServer(Config_->ChytHttpsServer, Poller_, Acceptor_, GetControlInvoker());
        ChytApiHttpsServer_->AddHandler("/", AllowCors(ClickHouseHandler_));
    }

    SetNodeByYPath(
        orchidRoot,
        "/http_proxy",
        CreateVirtualNode(Api_->CreateOrchidService()));

    HttpProxyHeapUsageProfiler_ = New<TProxyHeapUsageProfiler>(
        GetControlInvoker(),
        Config_->HeapProfiler);

    if (Config_->PersistentStatePath) {
        PersistentStateManager_ = New<TPersistentStateManager>(
            *Config_->PersistentStatePath,
            Config_->VersionedBlobStorage,
            RootClient_,
            GetControlInvoker());
        DynamicConfigManager_->SubscribeAfterConfigChanged(
            BIND_NO_PROPAGATE(&TBootstrap::OnDynamicConfigApplied, MakeWeak(this)));
    }
}

bool TBootstrap::IsChytApiServerAddress(const NNet::TNetworkAddress& address) const
{
    return (ChytApiHttpServer_ && address == ChytApiHttpServer_->GetAddress())
        || (ChytApiHttpsServer_ && address == ChytApiHttpsServer_->GetAddress());
}

void TBootstrap::SetupClients()
{
    auto options = NApi::TClientOptions::FromUser(NSecurityClient::RootUserName);
    RootClient_ = Connection_->CreateClient(options);

    NLogging::GetDynamicTableLogWriterFactory()->SetClient(RootClient_);
}

void TBootstrap::ReconfigureMemoryUsageTracker(
    i64 memoryLimit,
    const TMemoryLimitRatiosConfigPtr& memoryLimitRatios,
    const TNodeMemoryTrackerConfigPtr& newConfig)
{
    auto totalMemoryLimit = static_cast<i64>(memoryLimit * memoryLimitRatios->TotalMemoryLimitRatio);
    MemoryUsageTracker_->SetTotalLimit(totalMemoryLimit);

    auto heavyRequestMemoryLimit = static_cast<i64>(memoryLimit * memoryLimitRatios->HeavyRequestMemoryLimitRatio);
    MemoryUsageTracker_->SetCategoryLimit(
        EMemoryCategory::HeavyRequest,
        heavyRequestMemoryLimit);

    MemoryUsageTracker_->Reconfigure(newConfig);
}

void TBootstrap::OnDynamicConfigChanged(
    const TProxyDynamicConfigPtr& oldConfig,
    const TProxyDynamicConfigPtr& newConfig)
{
    TSingletonManager::Reconfigure(newConfig);

    AccessLogger_->Reconfigure(newConfig->AccessLogger);

    i64 memoryLimit = Config_->MemoryLimits->Total.value_or(std::numeric_limits<i64>::max());
    if (newConfig->MemoryLimits->Total) {
        memoryLimit = *newConfig->MemoryLimits->Total;
    }

    auto role = Coordinator_->GetSelfEntry()->Role;

    ReconfigureMemoryUsageTracker(
        memoryLimit,
        GetOrDefault(
            newConfig->Api->RoleToMemoryLimitRatios,
            role,
            newConfig->Api->DefaultMemoryLimitRatios),
        newConfig->MemoryTracker);

    DynamicConfig_.Store(newConfig);

    BusServer_->Reconfigure(newConfig->BusServer);

    Coordinator_->GetTraceSampler()->UpdateConfig(newConfig->Tracing);

    if (newConfig->SignatureComponents || oldConfig->SignatureComponents) {
        YT_UNUSED_FUTURE(SignatureComponents_->Reconfigure(
            newConfig->SignatureComponents
                ? newConfig->SignatureComponents
                : Config_->SignatureComponents));
    }

    Connection_->GetMasterCellDirectorySynchronizer()->ApplyDynamicConfigOverride(newConfig->MasterCellDirectorySynchronizer);

    if (HeavyCommandThreadPool_) {
        HeavyCommandThreadPool_->SetThreadCount(
            newConfig->HeavyCommandThreadPoolSize.value_or(*Config_->HeavyCommandThreadPoolSize));
    } else if (newConfig->HeavyCommandThreadPoolSize) {
        YT_TLOG_WARNING("Heavy command thread pool size from dynamic config ignored since the pool is not enabled in static config")
            .With("ThreadCount", *newConfig->HeavyCommandThreadPoolSize);
    }

    AuthenticationManager_->Reconfigure(newConfig->Auth);
    if (TvmOnlyAuthenticationManager_) {
        TvmOnlyAuthenticationManager_->Reconfigure(newConfig->Auth);
    }

    ServiceLocator_->GetServiceOrThrow<TSolomonExporterPtr>()->Reconfigure(newConfig->SolomonExporter);
}

void TBootstrap::OnDynamicConfigApplied(const TProxyDynamicConfigPtr& /*oldConfig*/)
{
    PersistentStateManager_->UpdateDynamicConfig(DynamicConfigManager_->GetConfigNode());
}

void TBootstrap::OnInitialDynamicConfigLoaded(const TError& error)
{
    if (!error.IsOK()) {
        YT_TLOG_WARNING("Failed to load initial dynamic config for HTTP proxy snapshot")
            .With(error);
        return;
    }

    PersistentStateManager_->UpdateDynamicConfig(DynamicConfigManager_->GetConfigNode());
}

void TBootstrap::HandleRequest(
    const NHttp::IRequestPtr& req,
    const NHttp::IResponseWriterPtr& rsp)
{
    rsp->SetStatus(EStatusCode::OK);
    if (req->GetUrl().Path == "/service") {
        ReplyJson(rsp, [&] (NYson::IYsonConsumer* json) {
            BuildYsonFluently(json)
                .BeginMap()
                    .Item("start_time").Value(StartTime_)
                    .Item("version").Value(GetVersion())
                .EndMap();
        });
    } else {
        WaitFor(rsp->WriteBody(TSharedRef::FromString(std::string(GetVersion()))))
            .ThrowOnError();
    }
}

TFuture<void> TBootstrap::Run()
{
    return BIND(&TBootstrap::DoRun, MakeStrong(this))
        .AsyncVia(GetControlInvoker())
        .Run();
}

void TBootstrap::DoStart()
{
    DynamicConfigManager_->Start();

    if (PersistentStateManager_) {
        auto updateError = WaitFor(DynamicConfigManager_->GetConfigLoadedFuture()
            .ToUncancelable()
            .WithTimeout(Config_->PersistentStateMasterCheckTimeout));
        if (!updateError.IsOK()) {
            YT_TLOG_WARNING("Failed to complete initial dynamic config update")
                .With(updateError);
        }

        if (!DynamicConfigManager_->IsConfigLoaded()) {
            if (auto state = PersistentStateManager_->Load()) {
                if (DynamicConfigManager_->LoadConfigFromSnapshot(state->DynamicConfig)) {
                    PersistentStateManager_->MarkSnapshotApplied();
                }
            }
        }

        PersistentStateManager_->Start();
        DynamicConfigManager_->GetConfigLoadedFuture().Subscribe(
            BIND(&TBootstrap::OnInitialDynamicConfigLoaded, MakeWeak(this))
                .Via(GetControlInvoker()));
    }

    MonitoringServer_->Start();
    if (MonitoringHttpsServer_) {
        YT_TLOG_INFO("Listening for HTTPS monitoring requests")
            .With("Port", MonitoringHttpsServer_->GetAddress().GetPort());
        MonitoringHttpsServer_->Start();
    }

    // NB(pavook):
    // We don't wait for key rotation completion anywhere in bootstrap, because proxy bootstrap
    // should be possible even in master read-only mode.
    // So, we just throw on all signature-requiring operations until the key rotation actually happens.
    YT_UNUSED_FUTURE(DynamicConfigManager_->GetConfigLoadedFuture().Apply(
        BIND(&TSignatureComponents::StartRotation, SignatureComponents_)
            .AsyncVia(GetControlInvoker())));

    ApiHttpServer_->Start();
    if (ApiHttpsServer_) {
        ApiHttpsServer_->Start();
    }
    if (TvmOnlyApiHttpServer_) {
        TvmOnlyApiHttpServer_->Start();
    }
    if (TvmOnlyApiHttpsServer_) {
        TvmOnlyApiHttpsServer_->Start();
    }
    if (ChytApiHttpServer_) {
        ChytApiHttpServer_->Start();
    }
    if (ChytApiHttpsServer_) {
        ChytApiHttpsServer_->Start();
    }
    Coordinator_->Start();

    AuthenticationManager_->Start();

    MemoryUsageTracker_->Start();

    RpcServer_->Start();
}

const IInvokerPtr& TBootstrap::GetControlInvoker() const
{
    return Control_->GetInvoker();
}

const TProxyBootstrapConfigPtr& TBootstrap::GetConfig() const
{
    return Config_;
}

TProxyDynamicConfigPtr TBootstrap::GetDynamicConfig() const
{
    return DynamicConfig_.Acquire();
}

const NApi::IClientPtr& TBootstrap::GetRootClient() const
{
    return RootClient_;
}

const NApi::NNative::IConnectionPtr& TBootstrap::GetNativeConnection() const
{
    return Connection_;
}

const NDriver::IDriverPtr& TBootstrap::GetDriverV3() const
{
    return DriverV3_;
}

const NDriver::IDriverPtr& TBootstrap::GetDriverV4() const
{
    return DriverV4_;
}

const TCoordinatorPtr& TBootstrap::GetCoordinator() const
{
    return Coordinator_;
}

const IAccessCheckerPtr& TBootstrap::GetAccessChecker() const
{
    return AccessChecker_;
}

const TCompositeHttpAuthenticatorPtr& TBootstrap::GetHttpAuthenticator() const
{
    return HttpAuthenticator_;
}

const IAuthenticationManagerPtr& TBootstrap::GetAuthenticationManager() const
{
    return AuthenticationManager_;
}

const IDynamicConfigManagerPtr& TBootstrap::GetDynamicConfigManager() const
{
    return DynamicConfigManager_;
}

const IPollerPtr& TBootstrap::GetPoller() const
{
    return Poller_;
}

const INodeMemoryTrackerPtr& TBootstrap::GetMemoryUsageTracker() const
{
    return MemoryUsageTracker_;
}

const TApiPtr& TBootstrap::GetApi() const
{
    return Api_;
}

IHttpHandlerPtr TBootstrap::AllowCors(IHttpHandlerPtr nextHandler) const
{
    return New<TCallbackHandler>(BIND_NO_PROPAGATE([config = Config_, nextHandler] (
        const IRequestPtr& req,
        const IResponseWriterPtr& rsp)
    {
        if (MaybeHandleCors(req, rsp, config->Api->Cors)) {
            return;
        }

        nextHandler->HandleRequest(req, rsp);
    }));
}

void TBootstrap::RegisterRoutes(const NHttp::IServerPtr& server)
{
    server->AddHandler("/auth/whoami", AllowCors(HttpAuthenticator_));
    server->AddHandler("/api/", AllowCors(Api_));
    server->AddHandler("/hosts/", AllowCors(HostsHandler_));
    server->AddHandler("/cluster_connection/", AllowCors(ClusterConnectionHandler_));
    server->AddHandler("/ping/", AllowCors(PingHandler_));
    if (CypressCookieLoginHandler_) {
        server->AddHandler("/login/", CypressCookieLoginHandler_);
    }

    server->AddHandler("/internal/discover_versions/v2", AllowCors(DiscoverVersionsHandler_));

    SolomonProxy_->Register("/solomon_proxy", server);

    server->AddHandler("/version", AllowCors(MakeStrong(this)));
    server->AddHandler("/service", AllowCors(MakeStrong(this)));

    // ClickHouse.
    server->AddHandler("/query", AllowCors(ClickHouseHandler_));
    server->AddHandler("/chyt", AllowCors(ClickHouseHandler_));

    if (!Config_->UIRedirectUrl.empty()) {
        server->AddHandler("/", New<TCallbackHandler>(BIND([config = Config_] (
            const IRequestPtr& req,
            const IResponseWriterPtr& rsp)
        {
            if (req->GetUrl().Path == "/auth" || req->GetUrl().Path == "/auth/") {
                rsp->SetStatus(EStatusCode::SeeOther);
                rsp->GetHeaders()->Add("Location", "https://oauth.yt.yandex.net");
            } else if (req->GetUrl().Path == "/" || req->GetUrl().Path == "/ui") {
                rsp->SetStatus(EStatusCode::SeeOther);
                rsp->GetHeaders()->Add("Location", Format("%v?%v", config->UIRedirectUrl, req->GetUrl().RawQuery));
            } else {
                rsp->SetStatus(EStatusCode::NotFound);
            }

            WaitFor(rsp->Close())
                .ThrowOnError();
        })));
    }
}

////////////////////////////////////////////////////////////////////////////////

TBootstrapPtr CreateHttpProxyBootstrap(
    TProxyBootstrapConfigPtr config,
    INodePtr configNode,
    IServiceLocatorPtr serviceLocator)
{
    return New<TBootstrap>(
        std::move(config),
        std::move(configNode),
        std::move(serviceLocator));
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NHttpProxy
