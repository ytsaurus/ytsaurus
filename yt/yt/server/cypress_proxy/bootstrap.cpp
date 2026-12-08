#include "bootstrap.h"

#include "private.h"

#include "cypress_transaction_service.h"
#include "dynamic_config_manager.h"
#include "embedded_api_service.h"
#include "internal_api_service.h"
#include "master_connector.h"
#include "object_service.h"
#include "ban_service.h"
#include "response_keeper.h"
#include "sequoia_service.h"
#include "user_directory.h"
#include "user_directory_synchronizer.h"

#include <yt/yt/server/lib/admin/admin_service.h>

#include <yt/yt/server/lib/cypress_proxy/config.h>

#include <yt/yt/server/lib/cypress_registrar/cypress_registrar.h>

#include <yt/yt/server/lib/misc/address_helpers.h>

#include <yt/yt/server/lib/api_service/api_service.h>
#include <yt/yt/server/lib/api_service/proxy_coordinator.h>

#include <yt/yt/ytlib/api/native/client.h>
#include <yt/yt/ytlib/api/native/config.h>
#include <yt/yt/ytlib/api/native/connection.h>
#include <yt/yt/ytlib/api/native/helpers.h>

#include <yt/yt/ytlib/cell_master_client/cell_directory.h>
#include <yt/yt/ytlib/cell_master_client/cell_directory_synchronizer.h>

#include <yt/yt/ytlib/hive/cluster_directory.h>
#include <yt/yt/ytlib/hive/cluster_directory_synchronizer.h>

#include <yt/yt/ytlib/distributed_throttler/distributed_throttler.h>

#include <yt/yt/ytlib/sequoia_client/client.h>
#include <yt/yt/ytlib/sequoia_client/connection.h>
#include <yt/yt/ytlib/sequoia_client/public.h>
#include <yt/yt/ytlib/sequoia_client/sequoia_reign.h>
#include <yt/yt/ytlib/sequoia_client/table_descriptor.h>

#include <yt/yt/client/logging/dynamic_table_log_writer.h>

#include <yt/yt/library/orchid/orchid_service.h>

#include <yt/yt/library/coredumper/public.h>

#include <yt/yt/library/monitoring/http_integration.h>

#include <yt/yt/library/profiling/solomon/exporter.h>
#include <yt/yt/library/profiling/solomon/public.h>

#include <yt/yt/library/program/build_attributes.h>
#include <yt/yt/library/program/config.h>
#include <yt/yt/library/program/helpers.h>

#include <yt/yt/library/fusion/service_locator.h>

#include <yt/yt/core/bus/tcp/server.h>

#include <yt/yt/core/concurrency/action_queue.h>
#include <yt/yt/core/concurrency/fair_share_thread_pool.h>

#include <yt/yt/core/http/server.h>

#include <yt/yt/core/https/server.h>

#include <yt/yt/core/net/local_address.h>

#include <yt/yt/core/rpc/authentication_identity.h>
#include <yt/yt/core/rpc/caching_channel_factory.h>
#include <yt/yt/core/rpc/local_channel.h>
#include <yt/yt/core/rpc/server.h>

#include <yt/yt/core/rpc/bus/channel.h>
#include <yt/yt/core/rpc/bus/server.h>

#include <yt/yt/core/ytree/virtual.h>

#include <yt/yt/core/misc/configurable_singleton_def.h>
#include <yt/yt/core/misc/sync_cache.h>

namespace NYT::NCypressProxy {

using namespace NAdmin;
using namespace NConcurrency;
using namespace NCoreDump;
using namespace NDistributedThrottler;

using namespace NMonitoring;
using namespace NNet;
using namespace NOrchid;

using namespace NSequoiaClient;
using namespace NYTree;
using namespace NFusion;
using namespace NServer;
using namespace NProfiling;

////////////////////////////////////////////////////////////////////////////////

constinit const auto Logger = CypressProxyLogger;

////////////////////////////////////////////////////////////////////////////////

namespace {

class TCachedSequoiaClient
    : public TSyncCacheValueBase<NRpc::TAuthenticationIdentity, TCachedSequoiaClient>
{
public:
    TCachedSequoiaClient(
        const NRpc::TAuthenticationIdentity& identity,
        ISequoiaClientPtr client)
        : TSyncCacheValueBase(identity)
        , Client_(std::move(client))
    { }

    ~TCachedSequoiaClient()
    {
        if (InvalidatedCallback_) {
            Client_->UnsubscribeInvalidated(InvalidatedCallback_);
        }
    }

    const ISequoiaClientPtr& GetClient() const
    {
        return Client_;
    }

    void SubscribeInvalidated(TCallback<void()> callback)
    {
        InvalidatedCallback_ = std::move(callback);
        Client_->SubscribeInvalidated(InvalidatedCallback_);
    }

private:
    const ISequoiaClientPtr Client_;
    TCallback<void()> InvalidatedCallback_;
};

////////////////////////////////////////////////////////////////////////////////

DECLARE_REFCOUNTED_CLASS(TSequoiaClientCache)

class TSequoiaClientCache
    : public TSyncSlruCacheBase<NRpc::TAuthenticationIdentity, TCachedSequoiaClient>
{
public:
    explicit TSequoiaClientCache(TSlruCacheConfigPtr config)
        : TSyncSlruCacheBase(std::move(config))
    { }
};

DEFINE_REFCOUNTED_TYPE(TSequoiaClientCache)

} // namespace

////////////////////////////////////////////////////////////////////////////////

class TBootstrap
    : public IBootstrap
{
public:
    TBootstrap(
        TCypressProxyBootstrapConfigPtr config,
        INodePtr configNode,
        IServiceLocatorPtr serviceLocator)
        : Config_(std::move(config))
        , ConfigNode_(std::move(configNode))
        , ServiceLocator_(std::move(serviceLocator))
        , ThreadPool_(CreateFairShareThreadPool(TCypressProxyDynamicConfig::DefaultThreadPoolSize, "CypressProxy"))
    {
        if (Config_->AbortOnUnrecognizedOptions) {
            AbortOnUnrecognizedOptions(Logger(), Config_);
        } else {
            WarnForUnrecognizedOptions(Logger(), Config_);
        }
    }

    TFuture<void> Run() override
    {
        return BIND(&TBootstrap::DoRun, MakeStrong(this))
            .AsyncVia(GetControlInvoker())
            .Run();
    }

    const TCypressProxyBootstrapConfigPtr& GetConfig() const override
    {
        return Config_;
    }

    const TDynamicConfigManagerPtr& GetDynamicConfigManager() const override
    {
        return DynamicConfigManager_;
    }

    const TUserDirectoryPtr& GetUserDirectory() const override
    {
        return UserDirectory_;
    }

    const IUserDirectorySynchronizerPtr& GetUserDirectorySynchronizer() const override
    {
        return UserDirectorySynchronizer_;
    }

    const NRpc::IAuthenticatorPtr& GetNativeAuthenticator() const override
    {
        return NativeAuthenticator_;
    }

    const IInvokerPtr& GetControlInvoker() const override
    {
        return ControlQueue_->GetInvoker();
    }

    const NApi::NNative::IConnectionPtr& GetNativeConnection() const override
    {
        return NativeConnection_;
    }

    const NApi::NNative::IClientPtr& GetNativeRootClient() const override
    {
        return NativeRootClient_;
    }

    bool IsSequoiaEnabled() const override
    {
        return NativeConnection_->IsSequoiaConfigured();
    }

    const ISequoiaConnectionPtr& GetSequoiaConnection() const override
    {
        return NativeConnection_->GetSequoiaConnection();
    }

    ISequoiaClientPtr GetOrCreateSequoiaClient(const NRpc::TAuthenticationIdentity& identity) override
    {
        auto cache = SequoiaClientCache_.Acquire();
        if (auto entry = cache->Find(identity)) {
            return entry->GetClient();
        }

        auto client = GetSequoiaConnection()->CreateClient(identity);
        auto cachedClient = New<TCachedSequoiaClient>(identity, std::move(client));
        if (cache->TryInsert(cachedClient, &cachedClient)) {
            cachedClient->SubscribeInvalidated(BIND_NO_PROPAGATE([
                weakCache = MakeWeak(cache),
                weakEntry = MakeWeak(cachedClient)
            ] {
                auto cache = weakCache.Lock();
                auto entry = weakEntry.Lock();
                if (cache && entry) {
                    cache->TryRemove(entry);
                }
            }));
        }

        return cachedClient->GetClient();
    }

    NApi::IClientPtr GetRootClient() const override
    {
        return NativeRootClient_;
    }

    const ISequoiaResponseKeeperPtr& GetResponseKeeper() const override
    {
        return ResponseKeeper_;
    }

    const IMasterConnectorPtr& GetMasterConnector() const override
    {
        return MasterConnector_;
    }

    const IBanServicePtr& GetBanService() const override
    {
        return BanService_;
    }

    IInvokerPtr GetInvoker(const NConcurrency::TFairShareThreadPoolTag& tag) const override
    {
        return ThreadPool_->GetInvoker(tag);
    }

    IDistributedThrottlerFactoryPtr CreateDistributedThrottlerFactory(
        TDistributedThrottlerConfigPtr config,
        IInvokerPtr invoker,
        const std::string& groupId,
        NLogging::TLogger logger,
        NProfiling::TProfiler profiler) const override
    {
        auto selfAddress = BuildServiceAddress(GetLocalHostName(), Config_->RpcPort);
        auto selfAddressCopy = selfAddress;
        return NDistributedThrottler::CreateDistributedThrottlerFactory(
            std::move(config),
            NativeConnection_->GetChannelFactory(),
            NativeConnection_,
            std::move(invoker),
            NYPath::TYPath(groupId),
            std::move(selfAddress),
            RpcServer_,
            std::move(selfAddressCopy),
            std::move(logger),
            NativeAuthenticator_,
            profiler);
    }

private:
    const TCypressProxyBootstrapConfigPtr Config_;
    const INodePtr ConfigNode_;
    const IServiceLocatorPtr ServiceLocator_;

    const IFairShareThreadPoolPtr ThreadPool_;

    const TActionQueuePtr ControlQueue_ = New<TActionQueue>("Control");

    NApi::NNative::IConnectionPtr NativeConnection_;
    NApi::NNative::IClientPtr NativeRootClient_;
    NRpc::IAuthenticatorPtr NativeAuthenticator_;

    TAtomicIntrusivePtr<TSequoiaClientCache> SequoiaClientCache_;

    ISequoiaResponseKeeperPtr ResponseKeeper_;

    NBus::IBusServerPtr BusServer_;
    NRpc::IServerPtr RpcServer_;
    NHttp::IServerPtr HttpServer_;
    NHttp::IServerPtr HttpsServer_;

    IObjectServicePtr ObjectService_;
    IBanServicePtr BanService_;
    NRpcProxy::IApiServicePtr ApiService_;

    IMapNodePtr OrchidRoot_;
    IMonitoringManagerPtr MonitoringManager_;

    TDynamicConfigManagerPtr DynamicConfigManager_;

    TUserDirectoryPtr UserDirectory_;
    IUserDirectorySynchronizerPtr UserDirectorySynchronizer_;

    IMasterConnectorPtr MasterConnector_;

    void OnSequoiaConnectionReconfigured(const NApi::NNative::TSequoiaConnectionConfigPtr& config)
    {
        // NB: Sequoia config is optional: it may remain null in connection config but
        // dummy Sequoia connection is still created.
        auto cache = New<TSequoiaClientCache>(config ? config->ClientCache : New<TSlruCacheConfig>());
        SequoiaClientCache_.Store(std::move(cache));
    }

    void DoRun()
    {
        DoInitialize();
        DoStart();
    }

    void DoInitialize()
    {
        if (!Config_->SkipSequoiaInitialization) {
            ITableDescriptor::ScheduleInitialization();
        }

        BusServer_ = NBus::NTcp::CreateBusServer(Config_->BusServer);
        RpcServer_ = NRpc::NBus::CreateBusServer(BusServer_);
        RpcServer_->Configure(Config_->RpcServer);
        HttpServer_ = NHttp::CreateServer(Config_->CreateMonitoringHttpServerConfig());
        if (auto httpsConfig = Config_->CreateMonitoringHttpsServerConfig()) {
            HttpsServer_ = NHttps::CreateServer(httpsConfig, /*pollerThreadCount*/ 1);
        }

        NApi::NNative::TConnectionOptions connectionOptions;
        connectionOptions.EnableClientSideCache = false;
        NativeConnection_ = NApi::NNative::CreateConnection(
            Config_->ClusterConnection,
            connectionOptions);

        GetSequoiaConnection()->SubscribeOnReconfigured(BIND_NO_PROPAGATE(
            &TBootstrap::OnSequoiaConnectionReconfigured,
            MakeWeak(this)));
        OnSequoiaConnectionReconfigured(NativeConnection_->GetConfig()->SequoiaConnection);

        NativeRootClient_ = NativeConnection_->CreateNativeClient(NApi::NNative::TClientOptions::Root());
        NativeAuthenticator_ = NApi::NNative::CreateNativeAuthenticator(NativeConnection_);

        NLogging::GetDynamicTableLogWriterFactory()->SetClient(NativeRootClient_);

        DynamicConfigManager_ = New<TDynamicConfigManager>(this);
        DynamicConfigManager_->SubscribeBeforeConfigChanged(BIND_NO_PROPAGATE(&TBootstrap::OnDynamicConfigChanged, Unretained(this)));

        UserDirectory_ = New<TUserDirectory>();
        UserDirectorySynchronizer_ = CreateUserDirectorySynchronizer(
            Config_->UserDirectorySynchronizer,
            GetRootClient(),
            UserDirectory_,
            GetControlInvoker(),
            Config_->Testing->EnableUserDirectoryPerRequestSync
                ? NApi::EMasterChannelKind::Follower
                : NApi::EMasterChannelKind::Cache);

        auto apiServiceProxyCoordinator = NRpcProxy::CreateProxyCoordinator();
        MasterConnector_ = CreateMasterConnector(this, apiServiceProxyCoordinator);

        NMonitoring::Initialize(
            HttpServer_,
            HttpsServer_,
            ServiceLocator_->GetServiceOrThrow<NProfiling::TSolomonExporterPtr>(),
            &MonitoringManager_,
            &OrchidRoot_);

        if (Config_->ExposeConfigInOrchid) {
            SetNodeByYPath(
                OrchidRoot_,
                "/config",
                CreateVirtualNode(ConfigNode_));
            SetNodeByYPath(
                OrchidRoot_,
                "/dynamic_config_manager",
                CreateVirtualNode(DynamicConfigManager_->GetOrchidService()));
        }
        SetBuildAttributes(
            OrchidRoot_,
            "cypress_proxy");
        SetNodeByYPath(
            OrchidRoot_,
            "/sequoia_reign",
            ConvertToNode(GetCurrentSequoiaReign()));
        SetNodeByYPath(
            OrchidRoot_,
            "/master_cell_directory",
            CreateVirtualNode(NativeConnection_->GetMasterCellDirectory()->GetOrchidService()));
        SetNodeByYPath(
            OrchidRoot_,
            "/ground_reign",
            ConvertToNode(ToUnderlying(GetCurrentGroundReign())));

        SetNodeByYPath(
            OrchidRoot_,
            "/sequoia_connection_reconfiguration_time",
            CreateVirtualNode(IYPathService::FromProducer(
                BIND_NO_PROPAGATE([this, weakThis = MakeWeak(this)] (NYson::IYsonConsumer* consumer) {
                    if (auto strongThis = weakThis.Lock()) {
                        BuildYsonFluently(consumer)
                            .Value(GetSequoiaConnection()->GetLastReconfigurationTime());
                    } else {
                        consumer->OnEntity();
                    }
                }))));

        RpcServer_->RegisterService(CreateOrchidService(
            OrchidRoot_,
            GetControlInvoker(),
            /*authenticator*/ nullptr));
        RpcServer_->RegisterService(CreateAdminService(
            GetControlInvoker(),
            ServiceLocator_->FindService<NCoreDump::ICoreDumperPtr>(),
            /*authenticator*/ nullptr));

        ResponseKeeper_ = CreateSequoiaResponseKeeper(GetDynamicConfigManager()->GetConfig()->ResponseKeeper, Logger());
        ObjectService_ = CreateObjectService(this);
        BanService_ = CreateBanService(this);
        RpcServer_->RegisterService(ObjectService_->GetService());
        RpcServer_->RegisterService(CreateCypressTransactionService(this));
        RpcServer_->RegisterService(CreateInternalApiService(this));
        RpcServer_->RegisterService(BanService_->GetService());
        ApiService_ = CreateEmbeddedApiService(
            this,
            std::move(apiServiceProxyCoordinator),
            NRpc::CreateLocalChannel(RpcServer_));
        RpcServer_->RegisterService(ApiService_);
        SetNodeByYPath(
            OrchidRoot_,
            "/api_service",
            CreateVirtualNode(ApiService_->CreateOrchidService()));
    }

    void DoStart()
    {
        NativeConnection_->GetClusterDirectorySynchronizer()->Start();
        NativeConnection_->GetMasterCellDirectorySynchronizer()->Start();

        MasterConnector_->Start();

        DynamicConfigManager_->Start();
        UserDirectorySynchronizer_->Start();

        YT_TLOG_INFO("Listening for HTTP requests")
            .With("Port", Config_->MonitoringPort);
        HttpServer_->Start();
        if (HttpsServer_) {
            YT_TLOG_INFO("Listening for HTTPS requests")
                .With("Port", HttpsServer_->GetAddress().GetPort());
            HttpsServer_->Start();
        }

        YT_TLOG_INFO("Listening for RPC requests")
            .With("Port", Config_->RpcPort);
        RpcServer_->Start();
    }

    void OnDynamicConfigChanged(
        const TCypressProxyDynamicConfigPtr& /*oldConfig*/,
        const TCypressProxyDynamicConfigPtr& newConfig)
    {
        TSingletonManager::Reconfigure(newConfig);

        ThreadPool_->SetThreadCount(newConfig->ThreadPoolSize);
        ResponseKeeper_->Reconfigure(newConfig->ResponseKeeper);
        BanService_->Reconfigure(newConfig->BanService);
        ApiService_->OnDynamicConfigChanged(newConfig->ApiService);
        ServiceLocator_->GetServiceOrThrow<TSolomonExporterPtr>()->Reconfigure(newConfig->SolomonExporter);
    }
};

////////////////////////////////////////////////////////////////////////////////

IBootstrapPtr CreateCypressProxyBootstrap(
    TCypressProxyBootstrapConfigPtr config,
    INodePtr configNode,
    IServiceLocatorPtr serviceLocator)
{
    return New<TBootstrap>(
        std::move(config),
        std::move(configNode),
        std::move(serviceLocator));
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NCypressProxy
