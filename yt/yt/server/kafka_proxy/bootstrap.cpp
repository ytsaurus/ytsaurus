#include "bootstrap.h"

#include "config.h"
#include "dynamic_config_manager.h"
#include "group_coordinator.h"
#include "private.h"
#include "request_handler.h"
#include "server.h"

#include <yt/yt/server/lib/admin/admin_service.h>

#include <yt/yt/server/lib/cypress_registrar/config.h>
#include <yt/yt/server/lib/cypress_registrar/cypress_registrar.h>

#include <yt/yt/server/lib/misc/address_helpers.h>

#include <yt/yt/ytlib/api/native/client.h>
#include <yt/yt/ytlib/api/native/connection.h>
#include <yt/yt/ytlib/api/native/helpers.h>

#include <yt/yt/ytlib/cell_master_client/cell_directory_synchronizer.h>

#include <yt/yt/ytlib/hive/cluster_directory_synchronizer.h>

#include <yt/yt/ytlib/queue_client/registration_manager.h>

#include <yt/yt/client/kafka/packet.h>

#include <yt/yt/client/logging/dynamic_table_log_writer.h>

#include <yt/yt/library/auth_server/authentication_manager.h>

#include <yt/yt/library/fusion/service_locator.h>

#include <yt/yt/library/monitoring/http_integration.h>

#include <yt/yt/library/orchid/orchid_service.h>

#include <yt/yt/library/profiling/solomon/exporter.h>

#include <yt/yt/library/program/build_attributes.h>
#include <yt/yt/library/program/config.h>
#include <yt/yt/library/program/helpers.h>

#include <yt/yt/core/bus/tcp/server.h>

#include <yt/yt/core/concurrency/action_queue.h>
#include <yt/yt/core/concurrency/thread_pool_poller.h>

#include <yt/yt/core/http/server.h>

#include <yt/yt/core/https/server.h>

#include <yt/yt/core/misc/configurable_singleton_def.h>

#include <yt/yt/core/net/local_address.h>

#include <yt/yt/core/rpc/caching_channel_factory.h>
#include <yt/yt/core/rpc/server.h>

#include <yt/yt/core/rpc/bus/channel.h>
#include <yt/yt/core/rpc/bus/server.h>

#include <yt/yt/core/ytree/virtual.h>

namespace NYT::NKafkaProxy {

using namespace NAdmin;
using namespace NApi;
using namespace NAuth;
using namespace NBus;
using namespace NBus::NTcp;

using namespace NConcurrency;

using namespace NKafka;
using namespace NMonitoring;
using namespace NOrchid;
using namespace NYTree;
using namespace NFusion;
using namespace NServer;
using namespace NProfiling;

////////////////////////////////////////////////////////////////////////////////

constinit const auto Logger = KafkaProxyLogger;

////////////////////////////////////////////////////////////////////////////////

class TBootstrap
    : public IBootstrap
{
public:
    TBootstrap(
        TProxyBootstrapConfigPtr config,
        INodePtr configNode,
        IServiceLocatorPtr serviceLocator)
        : Config_(std::move(config))
        , ConfigNode_(std::move(configNode))
        , ServiceLocator_(std::move(serviceLocator))
    {
        if (Config_->AbortOnUnrecognizedOptions) {
            AbortOnUnrecognizedOptions(Logger(), Config_);
        } else {
            WarnForUnrecognizedOptions(Logger(), Config_);
        }
    }

    TFuture<void> Run() final
    {
        return BIND(&TBootstrap::DoRun, MakeStrong(this))
            .AsyncVia(GetControlInvoker())
            .Run();
    }

    const TProxyBootstrapConfigPtr& GetConfig() const override
    {
        return Config_;
    }

    const TDynamicConfigManagerPtr& GetDynamicConfigManager() const override
    {
        return DynamicConfigManager_;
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

    const NApi::NNative::IClientPtr& GetNativeClient() const override
    {
        return NativeRootClient_;
    }

    NApi::IClientPtr GetRootClient() const override
    {
        return NativeRootClient_;
    }

    NConcurrency::IPollerPtr GetPoller() const override
    {
        return Poller_;
    }

    NConcurrency::IPollerPtr GetAcceptor() const override
    {
        return Acceptor_;
    }

private:
    const TProxyBootstrapConfigPtr Config_;
    const INodePtr ConfigNode_;
    const IServiceLocatorPtr ServiceLocator_;

    const TActionQueuePtr ControlQueue_ = New<TActionQueue>("Control");

    NApi::NNative::IConnectionPtr NativeConnection_;
    NApi::NNative::IClientPtr NativeRootClient_;
    NRpc::IAuthenticatorPtr NativeAuthenticator_;

    NAuth::IAuthenticationManagerPtr AuthenticationManager_;

    NConcurrency::IThreadPoolPollerPtr Poller_;
    NConcurrency::IThreadPoolPollerPtr Acceptor_;

    IRequestHandlerPtr RequestHandler_;
    IServerPtr Server_;

    NRpc::IServerPtr RpcServer_;

    NHttp::IServerPtr HttpServer_;
    NHttp::IServerPtr HttpsServer_;

    IMapNodePtr OrchidRoot_;
    IMonitoringManagerPtr MonitoringManager_;
    ICypressRegistrarPtr CypressRegistrar_;

    TDynamicConfigManagerPtr DynamicConfigManager_;

    void DoRun()
    {
        DoInitialize();
        DoStart();
    }

    void DoInitialize()
    {
        HttpServer_ = NHttp::CreateServer(Config_->CreateMonitoringHttpServerConfig());
        if (auto httpsConfig = Config_->CreateMonitoringHttpsServerConfig()) {
            HttpsServer_ = NHttps::CreateServer(httpsConfig, /*pollerThreadCount*/ 1);
        }

        NApi::NNative::TConnectionOptions connectionOptions;
        connectionOptions.CreateQueueConsumerRegistrationManager = true;
        NativeConnection_ = NApi::NNative::CreateConnection(Config_->ClusterConnection, std::move(connectionOptions));

        SetupClusterConnectionDynamicConfigUpdate(
            NativeConnection_,
            NApi::NNative::EClusterConnectionDynamicConfigPolicy::FromClusterDirectory,
            /*staticClusterConnectionNode*/ nullptr,
            Logger());

        NativeRootClient_ = NativeConnection_->CreateNativeClient(NNative::TClientOptions::Root());
        NativeAuthenticator_ = NApi::NNative::CreateNativeAuthenticator(NativeConnection_);

        NLogging::GetDynamicTableLogWriterFactory()->SetClient(NativeRootClient_);

        DynamicConfigManager_ = New<TDynamicConfigManager>(this);
        DynamicConfigManager_->SubscribeBeforeConfigChanged(BIND(&TBootstrap::OnDynamicConfigChanged, Unretained(this)));

        {
            TCypressRegistrarOptions options{
                .RootPath = Format("%v/%v", KafkaProxiesInstancesPath, NNet::BuildServiceAddress(
                    NNet::GetLocalHostName(),
                    Config_->Server->Port)),
                .OrchidRemoteAddresses = GetLocalAddresses(/*addresses*/ {}, Config_->RpcPort),
                .ExpireSelf = true,
            };
            CypressRegistrar_ = CreateCypressRegistrar(
                std::move(options),
                Config_->CypressRegistrar,
                NativeRootClient_,
                GetControlInvoker());
        }

        NMonitoring::Initialize(
            HttpServer_,
            HttpsServer_,
            ServiceLocator_->GetServiceOrThrow<NProfiling::TSolomonExporterPtr>(),
            &MonitoringManager_,
            &OrchidRoot_);

        SetNodeByYPath(
            OrchidRoot_,
            "/config",
            CreateVirtualNode(ConfigNode_));
        SetNodeByYPath(
            OrchidRoot_,
            "/dynamic_config_manager",
            CreateVirtualNode(DynamicConfigManager_->GetOrchidService()));
        SetNodeByYPath(
            OrchidRoot_,
            "/cluster_connection",
            CreateVirtualNode(NativeConnection_->GetOrchidService()));
        SetBuildAttributes(
            OrchidRoot_,
            "cypress_proxy");

        Poller_ = CreateThreadPoolPoller(
            DynamicConfigManager_->GetConfig()->PollerThreadCount,
            "KafkaPoller");

        Acceptor_ = CreateThreadPoolPoller(
            DynamicConfigManager_->GetConfig()->AcceptorThreadCount,
            "KafkaAcceptor");

        AuthenticationManager_ = CreateAuthenticationManager(
            Config_->Auth,
            Poller_,
            NativeRootClient_);

        auto groupCoordinatorManager = CreateGroupCoordinatorManager();

        RequestHandler_ = CreateRequestHandler(
            Config_,
            NativeConnection_,
            AuthenticationManager_,
            groupCoordinatorManager);

        Server_ = CreateServer(
            Config_->Server,
            Poller_,
            Acceptor_,
            GetControlInvoker(),
            RequestHandler_);

        RpcServer_ = NRpc::NBus::CreateBusServer(CreateBusServer(Config_->BusServer));

        RpcServer_->RegisterService(CreateOrchidService(
            OrchidRoot_,
            GetControlInvoker(),
            /*authenticator*/ nullptr));
    }

    void DoStart()
    {
        DynamicConfigManager_->Start();

        YT_TLOG_INFO("Listening for HTTP requests")
            .With("Port", Config_->MonitoringPort);
        HttpServer_->Start();
        if (HttpsServer_) {
            YT_TLOG_INFO("Listening for HTTPS requests")
                .With("Port", HttpsServer_->GetAddress().GetPort());
            HttpsServer_->Start();
        }

        YT_TLOG_INFO("Listening for Kafka requests")
            .With("Port", Config_->Port);
        Server_->Start();

        RpcServer_->Start();

        NativeConnection_->GetClusterDirectorySynchronizer()->Start();
        NativeConnection_->GetMasterCellDirectorySynchronizer()->Start();
        NativeConnection_->GetQueueConsumerRegistrationManagerOrThrow()->StartSync();

        CypressRegistrar_->Start();
    }

    void OnDynamicConfigChanged(
        const TProxyDynamicConfigPtr& /*oldConfig*/,
        const TProxyDynamicConfigPtr& newConfig)
    {
        TSingletonManager::Reconfigure(newConfig);

        Poller_->SetThreadCount(newConfig->PollerThreadCount);
        Acceptor_->SetThreadCount(newConfig->AcceptorThreadCount);

        RequestHandler_->OnDynamicConfigChanged(newConfig);
        ServiceLocator_->GetServiceOrThrow<TSolomonExporterPtr>()->Reconfigure(newConfig->SolomonExporter);
    }
};

////////////////////////////////////////////////////////////////////////////////

IBootstrapPtr CreateKafkaProxyBootstrap(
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

} // namespace NYT::NKafkaProxy
