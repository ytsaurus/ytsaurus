#include "bootstrap.h"

#include "clickhouse_server.h"
#include "clickhouse_service.h"
#include "config.h"
#include "dynamic_config_manager.h"
#include "host.h"
#include "launcher_compatibility.h"
#include "query_registry.h"
#include "query_service.h"
#include "stack_size_checker.h"

#include <yt/yt/server/lib/admin/admin_service.h>

#include <yt/yt/ytlib/api/native/connection.h>
#include <yt/yt/ytlib/api/native/helpers.h>

#include <yt/yt/ytlib/hive/cluster_directory_synchronizer.h>

#include <yt/yt/ytlib/node_tracker_client/node_directory_synchronizer.h>

#include <yt/yt/library/coredumper/coredumper.h>

#include <yt/yt/library/monitoring/http_integration.h>
#include <yt/yt/library/monitoring/monitoring_manager.h>

#include <yt/yt/library/program/build_attributes.h>
#include <yt/yt/library/program/config.h>

#include <yt/yt/library/orchid/orchid_service.h>

#include <yt/yt/library/signals/signal_registry.h>

#include <yt/yt/core/concurrency/scheduler_api.h>
#include <yt/yt/core/concurrency/thread_pool.h>

#include <yt/yt/core/bus/tcp/server.h>

#include <yt/yt/core/misc/crash_handler.h>

#include <yt/yt/core/logging/log_manager.h>

#include <yt/yt/core/http/server.h>

#include <yt/yt/core/rpc/bus/server.h>

#include <yt/yt/core/ytree/attributes.h>
#include <yt/yt/core/ytree/fluent.h>
#include <yt/yt/core/ytree/virtual.h>
#include <yt/yt/core/ytree/ypath_client.h>
#include <yt/yt/core/ytree/ypath_service.h>

#include <contrib/clickhouse/src/Common/Exception.h>

namespace NYT::NClickHouseServer {

using namespace NAdmin;
using namespace NApi;
using namespace NApi::NNative;
using namespace NBus;
using namespace NConcurrency;
using namespace NMonitoring;
using namespace NOrchid;
using namespace NProfiling;
using namespace NRpc;
using namespace NYTree;
using namespace NSignals;

////////////////////////////////////////////////////////////////////////////////

constinit const auto Logger = ClickHouseYtLogger;

////////////////////////////////////////////////////////////////////////////////

// See the comment in stack_size_checker.h.
static const auto UnusedValue = IgnoreMe();

////////////////////////////////////////////////////////////////////////////////

TBootstrap::TBootstrap(
    TClickHouseServerBootstrapConfigPtr config,
    INodePtr configNode)
    : Config_(std::move(config))
    , ConfigNode_(std::move(configNode))
{
    WarnForUnrecognizedOptions(Logger(), Config_);
}

void TBootstrap::Run()
{
    ControlQueue_ = New<TActionQueue>("Control");
    RpcQueryServiceThreadPool_ = CreateThreadPool(Config_->RpcQueryServiceThreadCount, "RpcQueryService");

    try {
        WaitFor(BIND(&TBootstrap::DoRun, this)
            .AsyncVia(GetControlInvoker())
            .Run())
            .ThrowOnError();
    } catch (const std::exception& ex) {
        // Make best-effort check that error is an "Address already in use" error.
        // There is no way to deterministically prevent that in some environments
        // (like dist build or local run), so we just perform graceful exit in this case.
        auto what = TString(ex.what());
        TString AddressAlreadyInUse = "Address already in use";
        if (what.find(AddressAlreadyInUse) != TString::npos) {
            _exit(0);
        } else {
            throw;
        }
    }

    Sleep(TDuration::Max());
}

void TBootstrap::DoRun()
{
    YT_TLOG_INFO("Starting ClickHouse server");

    // TODO(gepardo): Add authentication here.

    ValidateLauncherCompatibility(Config_->Launcher);

    // Set up crash handlers.
    TSignalRegistry::Get()->PushCallback(AllCrashSignals, [this] { HandleCrashSignal(); });
    TSignalRegistry::Get()->PushCallback(AllCrashSignals, CrashSignalHandler);
    TSignalRegistry::Get()->PushDefaultSignalHandler(AllCrashSignals);

    InitializeConnection();

    HttpServer_ = NHttp::CreateServer(Config_->CreateMonitoringHttpServerConfig());
    SolomonExporter_ = New<NProfiling::TSolomonExporter>(Config_->SolomonExporter);
    SolomonExporter_->Start();

    NYTree::IMapNodePtr orchidRoot;
    NMonitoring::Initialize(
        HttpServer_,
        SolomonExporter_,
        &MonitoringManager_,
        &orchidRoot);

    if (Config_->ExposeConfigInOrchid) {
        SetNodeByYPath(
            orchidRoot,
            "/config",
            ConfigNode_);
        SetNodeByYPath(
            orchidRoot,
            "/cluster_connection",
            CreateVirtualNode(Connection_->GetOrchidService()));
    }
    SetBuildAttributes(
        orchidRoot,
        "clickhouse_server");

    if (Config_->CoreDumper) {
        CoreDumper_ = NCoreDump::CreateCoreDumper(Config_->CoreDumper);
    }

    BusServer_ = CreateBusServer(Config_->BusServer);

    RpcServer_ = NRpc::NBus::CreateBusServer(BusServer_);

    RpcServer_->RegisterService(CreateAdminService(
        GetControlInvoker(),
        CoreDumper_,
        /*authenticator*/ nullptr));
    RpcServer_->RegisterService(CreateOrchidService(
        orchidRoot,
        GetControlInvoker(),
        /*authenticator*/ nullptr));

    RpcServer_->Configure(Config_->RpcServer);

    {
        auto host = New<THost>(
            GetControlInvoker(),
            Connection_,
            Config_->GetPorts(),
            Config_->Yt);

        ClickHouseServer_ = CreateClickHouseServer(host.Get(), Config_->ClickHouse);
        // We dont need this caches, but they must be initialized to read system.server_settings, delete this when it's fixed in upstream.
        {
            auto context = ClickHouseServer_->GetContext();
            context->setMarkCache("", 0, 0);
            context->setUncompressedCache("", 0, 0);
            context->setIndexMarkCache("", 0, 0);
            context->setIndexUncompressedCache("", 0, 0);
            context->setMMappedFileCache(0);
            context->setQueryConditionCache(/*cache_policy*/ "", /*max_size_in_bytes*/ 0, /*size_ratio*/ 0);
        }
        host->InitSingletones();

        // NB: Host_ should be set only after it becomes ready to handle crash signals.
        Host_ = std::move(host);
    }

    RpcServer_->RegisterService(CreateClickHouseService(Host_.Get()));
    RpcServer_->RegisterService(CreateQueryService(Host_.Get(), RpcQueryServiceThreadPool_->GetInvoker()));

    if (Config_->DynamicConfigPath) {
        DynamicConfigManager_ = New<TDynamicConfigManager>(
            Config_,
            Host_->GetRootClient(),
            GetControlInvoker());
        DynamicConfigManager_->SubscribeBeforeConfigChanged(BIND_NO_PROPAGATE(
            &TBootstrap::OnDynamicConfigChanged,
            Unretained(this)));

        SetNodeByYPath(
            orchidRoot,
            "/dynamic_config",
            CreateVirtualNode(DynamicConfigManager_->GetOrchidService()));
    }

    SetNodeByYPath(
        orchidRoot,
        "/queries",
        CreateVirtualNode(Host_->GetQueryRegistry()->GetOrchidService()));

    SetNodeByYPath(
        orchidRoot,
        "/clique_discovery",
        CreateVirtualNode(IYPathService::FromProducer(BIND([host = Host_] (NYson::IYsonConsumer* consumer) {
            BuildYsonFluently(consumer)
                .BeginMap()
                    .DoFor(host->GetDiscoveryNodes(), [] (TFluentMap fluent, const auto& member) {
                        fluent.Item(member.first).Value(member.second->ToMap());
                    })
                .EndMap();
        }))));

    YT_TLOG_INFO("Monitoring HTTP server set up")
        .With("Port", Config_->MonitoringPort);
    HttpServer_->Start();

    if (DynamicConfigManager_) {
        DynamicConfigManager_->Start();
    }

    YT_TLOG_INFO("RPC server set up")
        .With("Port", Config_->RpcPort);
    RpcServer_->Start();

    ClickHouseServer_->Start();

    Host_->Start();

    // Bootstrap never dies, so it is _kinda_ safe.
    TSignalRegistry::Get()->PushCallback(SIGINT, [this] { HandleSigint(); });
}

void TBootstrap::InitializeConnection()
{
    auto clusterConnectionNode = ConfigNode_->AsMap()->GetChildOrThrow("cluster_connection");

    NNative::TConnectionOptions connectionOptions;
    connectionOptions.RetryRequestQueueSizeLimitExceeded = true;
    connectionOptions.CreateQueueConsumerRegistrationManager =
        Config_->Yt->CypressObjectRepository && Config_->Yt->MaterializedViews;

    Connection_ = CreateConnection(
        Config_->ClusterConnection,
        connectionOptions);

    if (Config_->ClusterConnectionDynamicConfigPolicy != EClusterConnectionDynamicConfigPolicy::FromStaticConfig) {
        // Cache sizes belong to the clique's memory budget, including overrides
        // applied by the bootstrap config postprocessor.
        auto cachePatch = BuildYsonNodeFluently()
            .BeginMap()
                .Item("block_cache").Value(Config_->ClusterConnection->Dynamic->BlockCache)
                .Item("chunk_meta_cache").Value(Config_->ClusterConnection->Dynamic->ChunkMetaCache)
            .EndMap();
        auto staticPatch = Config_->ClusterConnectionDynamicConfigPolicy == EClusterConnectionDynamicConfigPolicy::FromClusterDirectory
            ? cachePatch
            : PatchNode(clusterConnectionNode, cachePatch);

        SetupClusterConnectionDynamicConfigUpdate(
            Connection_,
            EClusterConnectionDynamicConfigPolicy::FromClusterDirectoryWithStaticPatch,
            staticPatch,
            Logger());
        Connection_->GetClusterDirectorySynchronizer()->Start();
    }

    // Kick-start node directory synchronizing; otherwise it will start only with first query.
    Connection_->GetNodeDirectorySynchronizer()->Start();
}

const IInvokerPtr& TBootstrap::GetControlInvoker() const
{
    return ControlQueue_->GetInvoker();
}

void TBootstrap::OnDynamicConfigChanged(
    const TClickHouseServerDynamicConfigPtr& /*oldConfig*/,
    const TClickHouseServerDynamicConfigPtr& newConfig)
{
    TSingletonManager::Reconfigure(newConfig);

    // Query settings precedence: query/session > explicit static/speclet >
    // dynamic config > built-in defaults.
    if (auto querySettingsNode = FindNodeByYPath(ConfigNode_, "/yt/query_settings")) {
        newConfig->Yt->QuerySettings->Load(
            querySettingsNode,
            /*postprocess*/ true,
            /*setDefaults*/ false);
    }

    Host_->Reconfigure(newConfig->Yt);
    SolomonExporter_->Reconfigure(newConfig->SolomonExporter);
}

void TBootstrap::HandleCrashSignal()
{
    // There is a data race in this check, but we are ok with that.
    if (Host_) {
        Host_->HandleCrashSignal();
    }
}

void TBootstrap::HandleSigint()
{
    ++SigintCounter_;
    if (Host_) {
        Host_->HandleSigint();
    }
    if (SigintCounter_ > 1) {
        WriteToStderr("*** Immediately stopping server due to second SIGINT ***\n");
        _exit(ToUnderlying(EServerExitCode::GracefulInterruption));
    }
    WriteToStderr("*** Gracefully stopping server due to SIGINT ***\n");
    YT_TLOG_INFO("Stopping server due to SIGINT");

    // Set up hard timeout to avoid hanging in interruption.
    TDelayedExecutor::Submit(
        BIND([] {
            WriteToStderr("*** Interuption timed out ***\n");
            _exit(ToUnderlying(EServerExitCode::InterruptionTimedOut));
        }),
        Config_->InterruptionTimeout,
        GetControlInvoker());

    auto discoveryStopFuture = OKFuture;
    auto electionStopFuture = OKFuture;
    if (Host_) {
        discoveryStopFuture = Host_->StopDiscovery();
        electionStopFuture = Host_->StopElectionManager(Config_->InterruptionTimeout / 2);
    } else {
        YT_TLOG_INFO("Host is not set up");
    }

    YT_UNUSED_FUTURE(discoveryStopFuture.Apply(BIND([this, electionStopFuture] {
        TDelayedExecutor::WaitForDuration(Config_->GracefulInterruptionDelay);
        if (Host_) {
            Y_UNUSED(WaitFor(Host_->GetIdleFuture()));
        }
        if (ClickHouseServer_) {
            ClickHouseServer_->Stop();
        }
        if (RpcServer_) {
            Y_UNUSED(WaitFor(RpcServer_->Stop()));
        }
        if (MonitoringManager_) {
            MonitoringManager_->Stop();
        }
        if (HttpServer_) {
            HttpServer_->Stop();
        }

        SolomonExporter_->Stop();

        auto electionStopError = WaitFor(electionStopFuture);
        if (!electionStopError.IsOK()) {
            YT_TLOG_WARNING("Continuing shutdown before leader election stopped")
                .With(electionStopError);
        }

        NLogging::TLogManager::Get()->Shutdown();
        WriteToStderr("*** Server gracefully stopped ***\n");
        _exit(ToUnderlying(EServerExitCode::GracefulInterruption));
    }).Via(GetControlInvoker())));
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NClickHouseServer
