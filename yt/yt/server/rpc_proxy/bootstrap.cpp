#include "bootstrap.h"

#include "access_checker.h"
#include "bundle_dynamic_config_manager.h"
#include "config.h"
#include "discovery_service.h"
#include "dynamic_config_manager.h"
#include "query_corpus_reporter.h"

#include <yt/yt/server/lib/api_service/api_service.h>
#include <yt/yt/server/lib/api_service/profilers.h>
#include <yt/yt/server/lib/api_service/private.h>
#include <yt/yt/server/lib/api_service/proxy_coordinator.h>

#include <yt/yt/server/lib/shuffle_server/shuffle_service.h>

#include <yt/yt/server/lib/admin/admin_service.h>
#include <yt/yt/server/lib/admin/restart_service.h>

#include <yt/yt/server/lib/misc/address_helpers.h>
#include <yt/yt/server/lib/misc/restart_manager.h>

#include <yt/yt/ytlib/api/native/config.h>
#include <yt/yt/ytlib/api/native/connection.h>
#include <yt/yt/ytlib/api/native/helpers.h>
#include <yt/yt/ytlib/api/native/pool_weight_provider.h>

#include <yt/yt/ytlib/cell_master_client/cell_directory_synchronizer.h>

#include <yt/yt/ytlib/dynamic_table_access_log/access_logger.h>
#include <yt/yt/ytlib/dynamic_table_access_log/config.h>

#include <yt/yt/ytlib/transaction_client/config.h>

#include <yt/yt/ytlib/queue_client/registration_manager.h>

#include <yt/yt/ytlib/hive/cluster_directory.h>
#include <yt/yt/ytlib/hive/cluster_directory_synchronizer.h>

#include <yt/yt/ytlib/node_tracker_client/node_directory_synchronizer.h>

#include <yt/yt/ytlib/misc/memory_usage_tracker.h>

#include <yt/yt/library/orchid/orchid_service.h>

#include <yt/yt/library/coredumper/public.h>

#include <yt/yt/library/profiling/solomon/exporter.h>
#include <yt/yt/library/profiling/solomon/public.h>
#include <yt/yt/library/profiling/solomon/registry.h>

#include <yt/yt/library/program/build_attributes.h>
#include <yt/yt/library/program/helpers.h>

#include <yt/yt/library/disk_manager/hotswap_manager.h>

#include <yt/yt/library/monitoring/http_integration.h>

#include <yt/yt/library/auth_server/authentication_manager.h>

#include <yt/yt/library/tracing/jaeger/sampler.h>

#include <yt/yt/library/fusion/service_locator.h>

#include <yt/yt/library/signature/components/components.h>

#include <yt/yt/client/logging/dynamic_table_log_writer.h>

#include <yt/yt/core/rpc/grpc/config.h>
#include <yt/yt/core/rpc/grpc/server.h>

#include <yt/yt/core/http/server.h>

#include <yt/yt/core/https/server.h>

#include <yt/yt/core/bus/public.h>
#include <yt/yt/core/bus/server.h>

#include <yt/yt/core/bus/tcp/config.h>
#include <yt/yt/core/bus/tcp/dispatcher.h>
#include <yt/yt/core/bus/tcp/server.h>

#include <yt/yt/core/concurrency/action_queue.h>
#include <yt/yt/core/concurrency/thread_pool.h>
#include <yt/yt/core/concurrency/thread_pool_poller.h>
#include <yt/yt/core/concurrency/two_level_fair_share_thread_pool.h>

#include <yt/yt/core/net/address.h>
#include <yt/yt/core/net/local_address.h>

#include <yt/yt/core/rpc/bus/server.h>

#include <yt/yt/core/rpc/server.h>

#include <yt/yt/core/ytree/virtual.h>
#include <yt/yt/core/ytree/ypath_client.h>

#include <yt/yt/core/misc/configurable_singleton_def.h>

namespace NYT::NRpcProxy {

using namespace NAdmin;
using namespace NApi;
using namespace NAuth;
using namespace NBus::NTcp;
using namespace NBus;
using namespace NConcurrency;
using namespace NFusion;
using namespace NLogging;
using namespace NMonitoring;
using namespace NNet;
using namespace NOrchid;
using namespace NProfiling;
using namespace NRpc;
using namespace NServer;
using namespace NShuffleServer;
using namespace NSignature;
using namespace NYTree;

////////////////////////////////////////////////////////////////////////////////

constinit const auto Logger = RpcProxyLogger;

////////////////////////////////////////////////////////////////////////////////

TBootstrap::TBootstrap(
    TProxyBootstrapConfigPtr config,
    INodePtr configNode,
    IServiceLocatorPtr serviceLocator)
    : Config_(std::move(config))
    , ConfigNode_(std::move(configNode))
    , ServiceLocator_(std::move(serviceLocator))
    , WorkerPool_(CreateTwoLevelFairShareThreadPool(Config_->WorkerThreadPoolSize, "Worker"))
    , WorkerWeightProvider_(NNative::CreateCachingCypressPoolWeightProvider(
        Config_->PoolWeightCache,
        /*client*/ nullptr,
        GetControlInvoker(),
        RpcProxyLogger()))
    , HttpPoller_(CreateThreadPoolPoller(1, "HttpPoller"))
{
    if (Config_->AbortOnUnrecognizedOptions) {
        AbortOnUnrecognizedOptions(Logger(), Config_);
    } else {
        WarnForUnrecognizedOptions(Logger(), Config_);
    }

    if (!Config_->ClusterConnection) {
        THROW_ERROR_EXCEPTION("Cluster connection is missing");
    }

    WorkerPool_->SetWeightProvider(WorkerWeightProvider_);
}

TBootstrap::~TBootstrap() = default;

TFuture<void> TBootstrap::Run()
{
    return BIND(&TBootstrap::DoRun, MakeStrong(this))
        .AsyncVia(GetControlInvoker())
        .Run();
}

void TBootstrap::DoRun()
{
    DoInitialize();
    DoStart();
}

void TBootstrap::DoInitialize()
{
    LocalAddresses_ = GetLocalAddresses(Config_->Addresses, Config_->RpcPort);

    YT_TLOG_INFO("Starting proxy")
        .With("LocalAddresses", GetValues(LocalAddresses_));

    MemoryUsageTracker_ = CreateNodeMemoryTracker(
        Config_->MemoryLimits->Total.value_or(std::numeric_limits<i64>::max()),
        New<TNodeMemoryTrackerConfig>(),
        /*limits*/ {},
        Logger(),
        RpcProxyProfiler().WithPrefix("/memory_usage"),
        GetControlInvoker());

    ReconfigureMemoryLimits(Config_->MemoryLimits);

    AccessLogger_ = NDynamicTableAccessLog::CreateAccessLogger(New<NDynamicTableAccessLog::TAccessLoggerConfig>());

    NApi::NNative::TConnectionOptions connectionOptions;
    connectionOptions.ConnectionInvoker = GetWorkerInvoker(ConnectionExecutionPoolName, DefaultExecutionTag);
    connectionOptions.RetryRequestQueueSizeLimitExceeded = Config_->RetryRequestQueueSizeLimitExceeded;
    connectionOptions.CreateQueueConsumerRegistrationManager = true;
    connectionOptions.AccessLogger = AccessLogger_;
    Connection_ = NApi::NNative::CreateConnection(
        Config_->ClusterConnection,
        std::move(connectionOptions),
        /*clusterDirectoryOverride*/ {},
        MemoryUsageTracker_);

    Connection_->GetClusterDirectorySynchronizer()->Start();
    Connection_->GetNodeDirectorySynchronizer()->Start();
    Connection_->GetQueueConsumerRegistrationManagerOrThrow()->StartSync();
    Connection_->GetMasterCellDirectorySynchronizer()->Start();

    NativeAuthenticator_ = NApi::NNative::CreateNativeAuthenticator(Connection_);

    RootClient_ = Connection_->CreateNativeClient(NNative::TClientOptions::FromUser(NSecurityClient::RootUserName));

    WorkerWeightProvider_->SetClient(RootClient_);

    NLogging::GetDynamicTableLogWriterFactory()->SetClient(RootClient_);

    AuthenticationManager_ = CreateAuthenticationManager(
        Config_,
        HttpPoller_,
        RootClient_);

    if (Config_->TvmOnlyRpcPort && Config_->TvmOnlyAuth) {
        TvmOnlyAuthenticationManager_ = CreateAuthenticationManager(
            Config_->TvmOnlyAuth,
            HttpPoller_,
            RootClient_);
    }

    auto ownerId = TOwnerId(BuildServiceAddress(GetLocalHostName(), Config_->RpcPort));
    SignatureComponents_ = New<TSignatureComponents>(
        Config_->SignatureComponents,
        std::move(ownerId),
        Connection_,
        GetControlInvoker());

    Connection_->SetSignatureGenerator(SignatureComponents_->GetSignatureGenerator());

    ProxyCoordinator_ = CreateProxyCoordinator();
    TraceSampler_ = New<NTracing::TSampler>();

    DynamicConfigManager_ = CreateDynamicConfigManager(
        Config_,
        ProxyCoordinator_,
        Connection_,
        GetControlInvoker());
    BundleDynamicConfigManager_ = CreateBundleDynamicConfigManager(
        Config_,
        ProxyCoordinator_,
        Connection_,
        GetControlInvoker());
    AccessChecker_ = CreateAccessChecker(
        Config_->AccessChecker,
        ProxyCoordinator_,
        Connection_,
        DynamicConfigManager_);

    BusServer_ = CreateBusServer(
        Config_->BusServer,
        GetYTPacketTranscoderFactory(),
        MemoryUsageTracker_->WithCategory(EMemoryCategory::Rpc),
        NCrypto::TCertProfiler{
            .Profiler = RpcProxyProfiler().WithPrefix("/bus_server"),
            .Invoker = GetWorkerInvoker(DefaultApiExecutionPoolName, DefaultExecutionTag),
        });

    if (Config_->PublicRpcPort) {
        PublicBusServer_ = CreateBusServer(
            Config_->PublicBusServer,
            GetYTPacketTranscoderFactory(),
            MemoryUsageTracker_->WithCategory(EMemoryCategory::Rpc),
            NCrypto::TCertProfiler{
                .Profiler = RpcProxyProfiler().WithPrefix("/public_bus_server"),
                .Invoker = GetWorkerInvoker(DefaultApiExecutionPoolName, DefaultExecutionTag),
            });
    }

    if (Config_->TvmOnlyRpcPort) {
        auto busConfigCopy = CloneYsonStruct(Config_->BusServer);
        busConfigCopy->Port = Config_->TvmOnlyRpcPort;
        TvmOnlyBusServer_ = CreateBusServer(
            busConfigCopy,
            GetYTPacketTranscoderFactory(),
            GetNullMemoryUsageTracker(),
            NCrypto::TCertProfiler{
                .Profiler = RpcProxyProfiler().WithPrefix("/tvm_only_bus_server"),
                .Invoker = GetWorkerInvoker(DefaultApiExecutionPoolName, DefaultExecutionTag),
            });
    }

    RpcServer_ = NRpc::NBus::CreateBusServer(BusServer_);
    RpcServer_->Configure(Config_->RpcServer);

    if (PublicBusServer_) {
        PublicRpcServer_ = NRpc::NBus::CreateBusServer(PublicBusServer_);
    }

    if (TvmOnlyBusServer_) {
        TvmOnlyRpcServer_ = NRpc::NBus::CreateBusServer(TvmOnlyBusServer_);
    }

    // Cycles are fine for bootstrap.
    DynamicConfigManager_->SubscribeBeforeConfigChanged(BIND_NO_PROPAGATE(&TBootstrap::OnDynamicConfigChanged, MakeStrong(this)));
    BundleDynamicConfigManager_->SubscribeBeforeConfigChanged(BIND_NO_PROPAGATE(&TBootstrap::OnBundleDynamicConfigChanged, MakeStrong(this)));

    HttpServer_ = NHttp::CreateServer(Config_->CreateMonitoringHttpServerConfig());
    if (auto httpsConfig = Config_->CreateMonitoringHttpsServerConfig()) {
        HttpsServer_ = NHttps::CreateServer(httpsConfig, /*pollerThreadCount*/ 1);
    }
}

void TBootstrap::DoStart()
{
    NYTree::IMapNodePtr orchidRoot;
    NMonitoring::Initialize(
        HttpServer_,
        HttpsServer_,
        ServiceLocator_->GetServiceOrThrow<NProfiling::TSolomonExporterPtr>(),
        &MonitoringManager_,
        &orchidRoot);
    NProfiling::TSolomonRegistry::Get()->SetDynamicTags({NProfiling::TTag{"proxy_role", DefaultRpcProxyRole}});

    if (Config_->ExposeConfigInOrchid) {
        SetNodeByYPath(
            orchidRoot,
            "/config",
            CreateVirtualNode(ConfigNode_));
        SetNodeByYPath(
            orchidRoot,
            "/dynamic_config_manager",
            CreateVirtualNode(DynamicConfigManager_->GetOrchidService()));
        SetNodeByYPath(
            orchidRoot,
            "/bundle_dynamic_config_manager",
            CreateVirtualNode(BundleDynamicConfigManager_->GetOrchidService()));
        SetNodeByYPath(
            orchidRoot,
            "/cluster_connection",
            CreateVirtualNode(Connection_->GetOrchidService()));
        SetNodeByYPath(
            orchidRoot,
            "/cluster_directory",
            CreateVirtualNode(Connection_->GetClusterDirectory()->GetOrchidService()));
    }
    if (auto hotswapManager = ServiceLocator_->FindService<NDiskManager::IHotswapManagerPtr>()) {
        SetNodeByYPath(
            orchidRoot,
            "/disk_monitoring",
            CreateVirtualNode(hotswapManager->GetOrchidService()));
    }
    SetBuildAttributes(
        orchidRoot,
        "proxy");

    auto orchidService = CreateOrchidService(
        orchidRoot,
        GetWorkerInvoker(OrchidExecutionPoolName, DefaultExecutionTag),
        NativeAuthenticator_);
    RpcServer_->RegisterService(orchidService);
    if (TvmOnlyRpcServer_) {
        TvmOnlyRpcServer_->RegisterService(orchidService);
    }

    QueryCorpusReporter_ = MakeQueryCorpusReporter(RootClient_);

    auto createApiService = [&] (const NAuth::IAuthenticationManagerPtr& authenticationManager) {
        return CreateApiService(
            Config_->ApiService,
            GetWorkerInvoker(DefaultApiExecutionPoolName, DefaultExecutionTag),
            [&] (const std::string& pool, const TFairShareThreadPoolTag& tag) { return this->GetWorkerInvoker(pool, tag); },
            Connection_,
            authenticationManager->GetRpcAuthenticator(),
            ProxyCoordinator_,
            AccessChecker_,
            TraceSampler_,
            RpcProxyLogger(),
            RpcProxyProfiler(),
            SignatureComponents_->GetSignatureValidator(),
            MemoryUsageTracker_,
            /*stickyTransactionPool*/ {},
            QueryCorpusReporter_);
    };

    ApiService_ = createApiService(AuthenticationManager_);
    if (TvmOnlyAuthenticationManager_) {
        TvmOnlyApiService_ = createApiService(TvmOnlyAuthenticationManager_);
    }

    RpcServer_->RegisterService(ApiService_);
    if (PublicRpcServer_) {
        PublicRpcServer_->RegisterService(ApiService_);
    }
    if (TvmOnlyRpcServer_ && TvmOnlyApiService_) {
        TvmOnlyRpcServer_->RegisterService(TvmOnlyApiService_);
    }

    {
        auto localServerAddress = BuildServiceAddress(GetLocalHostName(), Config_->RpcPort);
        ShuffleService_ = CreateShuffleService(
            GetWorkerInvoker(ShuffleExecutionPoolName, DefaultExecutionTag),
            RootClient_,
            localServerAddress,
            NativeAuthenticator_);
        RpcServer_->RegisterService(ShuffleService_);
        Connection_->RegisterShuffleService(localServerAddress);
    }

    DynamicConfigManager_->Initialize();
    DynamicConfigManager_->Start();

    BundleDynamicConfigManager_->Initialize();
    BundleDynamicConfigManager_->Start();

    MemoryUsageTracker_->Start();

    // NB: We must apply the first dynamic config before ApiService_ starts.
    YT_TLOG_INFO("Loading dynamic config for the first time");

    {
        auto error = WaitFor(DynamicConfigManager_->GetConfigLoadedFuture());
        YT_TLOG_FATAL_UNLESS(error.IsOK(), "Unexpected failure while waiting for the first dynamic config loaded")
            .With(error);
    }

    YT_TLOG_INFO("Dynamic config loaded");

    // NB(pavook):
    // We don't wait for key rotation completion anywhere in bootstrap, because proxy bootstrap
    // should be possible even in master read-only mode.
    // So, we just throw on all signature-requiring operations until the key rotation actually happens.
    YT_UNUSED_FUTURE(SignatureComponents_->StartRotation());

    QueryCorpusReporter_->Reconfigure(DynamicConfigManager_->GetConfig()->Api->QueryCorpusReporter);
    AccessLogger_->Reconfigure(DynamicConfigManager_->GetConfig()->AccessLogger);

    if (Config_->DiscoveryService->Enable) {
        DiscoveryService_ = CreateDiscoveryService(
            Config_,
            ProxyCoordinator_,
            Connection_,
            GetControlInvoker(),
            GetWorkerInvoker(DiscoveryExecutionPoolName, DefaultExecutionTag),
            LocalAddresses_);
        RpcServer_->RegisterService(DiscoveryService_);
        if (PublicRpcServer_) {
            PublicRpcServer_->RegisterService(DiscoveryService_);
        }
        if (TvmOnlyRpcServer_) {
            TvmOnlyRpcServer_->RegisterService(DiscoveryService_);
        }
    } else {
        ProxyCoordinator_->SetAvailableState(true);
    }

    if (Config_->GrpcServer) {
        GrpcServer_ = NRpc::NGrpc::CreateServer(Config_->GrpcServer);
        GrpcServer_->RegisterService(ApiService_);
        if (Config_->DiscoveryService->Enable) {
            GrpcServer_->RegisterService(DiscoveryService_);
        }
    }

    auto adminService = CreateAdminService(
        GetControlInvoker(),
        ServiceLocator_->FindService<NCoreDump::ICoreDumperPtr>(),
        NativeAuthenticator_);
    RpcServer_->RegisterService(adminService);
    if (TvmOnlyRpcServer_) {
        TvmOnlyRpcServer_->RegisterService(adminService);
    }

    auto restartManager = New<TRestartManager>(GetControlInvoker());
    RpcServer_->RegisterService(CreateRestartService(
        restartManager,
        GetControlInvoker(),
        RpcProxyLogger(),
        NativeAuthenticator_));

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

    if (PublicRpcServer_) {
        YT_TLOG_INFO("Listening for public RPC requests")
            .With("Port", Config_->PublicRpcPort);
        auto rpcServerConfigCopy = CloneYsonStruct(Config_->RpcServer);
        PublicRpcServer_->Configure(rpcServerConfigCopy);
        PublicRpcServer_->Start();
    }

    if (TvmOnlyRpcServer_) {
        YT_TLOG_INFO("Listening for TVM-only RPC requests")
            .With("Port", Config_->TvmOnlyRpcPort);
        auto rpcServerConfigCopy = CloneYsonStruct(Config_->RpcServer);
        TvmOnlyRpcServer_->Configure(rpcServerConfigCopy);
        TvmOnlyRpcServer_->Start();
    }

    if (Config_->GrpcServer) {
        const auto& addresses = Config_->GrpcServer->Addresses;
        YT_VERIFY(addresses.size() == 1);

        int port;
        NNet::ParseServiceAddress(addresses[0]->Address, nullptr, &port);

        YT_TLOG_INFO("Listening for GRPC requests")
            .With("Port", port);
        GrpcServer_->Start();
    }

    if (BusServer_) {
        SetNodeByYPath(
            orchidRoot,
            "/bus_server",
            CreateVirtualNode(BusServer_->GetOrchidService()));
    }

    if (PublicBusServer_) {
        SetNodeByYPath(
            orchidRoot,
            "/public_bus_server",
            CreateVirtualNode(PublicBusServer_->GetOrchidService()));
    }

    if (TvmOnlyBusServer_) {
        SetNodeByYPath(
            orchidRoot,
            "/tvm_only_bus_server",
            CreateVirtualNode(TvmOnlyBusServer_->GetOrchidService()));
    }

    SetNodeByYPath(
        orchidRoot,
        "/rpc_proxy",
        CreateVirtualNode(ApiService_->CreateOrchidService()));
    SetNodeByYPath(
        orchidRoot,
        "/restart_manager",
        CreateVirtualNode(restartManager->GetOrchidService()));

    RpcProxyHeapUsageProfiler_ = New<TProxyHeapUsageProfiler>(
        GetControlInvoker(),
        Config_->HeapProfiler);
}

void TBootstrap::ReconfigureMemoryLimits(const TProxyMemoryLimitsPtr& memoryLimits)
{
    if (memoryLimits->Total) {
        MemoryUsageTracker_->SetTotalLimit(*memoryLimits->Total);
    }

    const auto& staticLimits = Config_->MemoryLimits;
    auto totalLimit = MemoryUsageTracker_->GetTotalLimit();

    MemoryUsageTracker_->SetCategoryLimit(
        EMemoryCategory::HeavyRequest,
        memoryLimits->HeavyRequest.value_or(staticLimits->HeavyRequest.value_or(totalLimit)));

    MemoryUsageTracker_->SetCategoryLimit(
        EMemoryCategory::Rpc,
        memoryLimits->Rpc.value_or(staticLimits->Rpc.value_or(totalLimit)));
}

void TBootstrap::ReconfigureConnection(
    const TProxyDynamicConfigPtr& dynamicConfig,
    const TBundleProxyDynamicConfigPtr& bundleConfig)
{
    auto connectionConfig = CloneYsonStruct(dynamicConfig->ClusterConnection);
    const auto& clockManagerConfig = connectionConfig->ClockManager;
    if (bundleConfig->ClockClusterTag) {
        clockManagerConfig->ClockClusterTag = bundleConfig->ClockClusterTag;
    }

    Connection_->Reconfigure(connectionConfig);
}

void TBootstrap::OnDynamicConfigChanged(
    const TProxyDynamicConfigPtr& oldConfig,
    const TProxyDynamicConfigPtr& newConfig)
{
    Connection_->GetClusterDirectory()->Reconfigure(newConfig->RemoteClusterConnectionPatches);

    TSingletonManager::Reconfigure(newConfig);

    TraceSampler_->UpdateConfig(newConfig->Tracing);
    ApiService_->OnDynamicConfigChanged(newConfig->Api);
    BusServer_->Reconfigure(newConfig->BusServer);
    RpcServer_->OnDynamicConfigChanged(newConfig->RpcServer);
    QueryCorpusReporter_->Reconfigure(newConfig->Api->QueryCorpusReporter);
    AccessLogger_->Reconfigure(newConfig->AccessLogger);
    ServiceLocator_->GetServiceOrThrow<TSolomonExporterPtr>()->Reconfigure(newConfig->SolomonExporter);

    ReconfigureMemoryLimits(newConfig->MemoryLimits);
    MemoryUsageTracker_->Reconfigure(newConfig->MemoryTracker);

    ReconfigureConnection(newConfig, BundleDynamicConfigManager_->GetConfig());

    if (newConfig->SignatureComponents || oldConfig->SignatureComponents) {
        YT_UNUSED_FUTURE(SignatureComponents_->Reconfigure(
            newConfig->SignatureComponents
                ? newConfig->SignatureComponents
                : Config_->SignatureComponents));
    }

    Connection_->GetMasterCellDirectorySynchronizer()->ApplyDynamicConfigOverride(newConfig->MasterCellDirectorySynchronizer);

    WorkerWeightProvider_->SetOverrides(newConfig->WorkerPoolWeightOverrides);

    WorkerPool_->SetThreadCount(newConfig->WorkerThreadPoolSize.value_or(Config_->WorkerThreadPoolSize));

    AuthenticationManager_->Reconfigure(newConfig->Auth);
    if (TvmOnlyAuthenticationManager_) {
        TvmOnlyAuthenticationManager_->Reconfigure(newConfig->Auth);
    }

    NTcp::TDispatcher::Get()->GetXferPoller()->SetWorkerPool(
        newConfig->UseWorkerPoolForBusXfer
            ? WorkerPool_
            : nullptr);

    NRpc::TDispatcher::Get()->SetWorkerPool(
        newConfig->UseWorkerPoolForRpc
            ? WorkerPool_
            : nullptr);
}

void TBootstrap::OnBundleDynamicConfigChanged(
    const TBundleProxyDynamicConfigPtr& /*oldConfig*/,
    const TBundleProxyDynamicConfigPtr& newConfig)
{
    ReconfigureConnection(DynamicConfigManager_->GetConfig(), newConfig);
}

IInvokerPtr TBootstrap::GetWorkerInvoker(
    const std::string& poolName,
    const TFairShareThreadPoolTag& tag) const
{
    return WorkerPool_->GetInvoker(poolName, tag);
}

IInvokerPtr TBootstrap::GetControlInvoker() const
{
    return WorkerPool_->GetInvoker(ControlExecutionPoolName, DefaultExecutionTag);
}

////////////////////////////////////////////////////////////////////////////////

TBootstrapPtr CreateRpcProxyBootstrap(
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

} // namespace NYT::NRpcProxy
