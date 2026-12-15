#include "node.h"

#include "admin_http_handlers.h"
#include "admin_service.h"
#include "companion_profiling_proxy.h"
#include "config.h"
#include "debug_build_warning.h"
#include "endpoint_provider.h"
#include "jobtruck_log_writer.h"
#include "network_bandwidth.h"
#include "node_info.h"
#include "porto_tracker.h"
#include "private.h"
#include "queue_log_writer.h"
#include "root_clients_cache.h"

#include <yt/yt/flow/library/cpp/companion/client/companion_proxy.h>
#include <yt/yt/flow/library/cpp/companion/client/companion_singleton_state.h>
#include <yt/yt/flow/library/cpp/companion/client/config.h>

#include <yt/yt/flow/library/cpp/companion/manager/companion_manager.h>

#include <yt/yt/flow/library/cpp/controller/config.h>
#include <yt/yt/flow/library/cpp/controller/controller.h>
#include <yt/yt/flow/library/cpp/controller/controller_service.h>
#include <yt/yt/flow/library/cpp/controller/flow_executor.h>
#include <yt/yt/flow/library/cpp/controller/persisted_state_manager.h>
#include <yt/yt/flow/library/cpp/controller/throttler_host.h>
#include <yt/yt/flow/library/cpp/controller/worker_tracker.h>
#include <yt/yt/flow/library/cpp/controller/worker_tracker_service.h>
#include <yt/yt/flow/library/cpp/controller/yt_connector.h>

#include <yt/yt/flow/library/cpp/distributed_throttler/factory.h>

#include <yt/yt/flow/library/cpp/worker/buffer_state_manager.h>
#include <yt/yt/flow/library/cpp/worker/config.h>
#include <yt/yt/flow/library/cpp/worker/controller_connector.h>
#include <yt/yt/flow/library/cpp/worker/file_storage.h>
#include <yt/yt/flow/library/cpp/worker/input_manager.h>
#include <yt/yt/flow/library/cpp/worker/job.h>
#include <yt/yt/flow/library/cpp/worker/job_tracker.h>
#include <yt/yt/flow/library/cpp/worker/message_distributor.h>
#include <yt/yt/flow/library/cpp/worker/message_service.h>
#include <yt/yt/flow/library/cpp/worker/public.h>

#include <yt/yt/flow/library/cpp/common/authenticator.h>
#include <yt/yt/flow/library/cpp/common/column_evaluator_cache.h>
#include <yt/yt/flow/library/cpp/common/internal_urls.h>
#include <yt/yt/flow/library/cpp/common/job_directory.h>
#include <yt/yt/flow/library/cpp/common/payload_converter.h>
#include <yt/yt/flow/library/cpp/common/spec.h>
#include <yt/yt/flow/library/cpp/common/stream_spec_storage.h>
#include <yt/yt/flow/library/cpp/common/yt_connector.h>

#include <yt/yt/flow/library/cpp/misc/backtrace_ypath_service.h>
#include <yt/yt/flow/library/cpp/misc/crash_recorder.h>
#include <yt/yt/flow/library/cpp/misc/node_info.h>
#include <yt/yt/flow/library/cpp/status_profiler/status_profiler.h>

#include <yt/yt/flow/library/cpp/native_client/public.h>

#include <yt/yt/client/api/client.h>
#include <yt/yt/client/api/options.h>
#include <yt/yt/client/api/rpc_proxy/config.h>

#include <yt/yt/library/monitoring/http_integration.h>
#include <yt/yt/library/monitoring/monitoring_manager.h>

#include <yt/yt/library/orchid/orchid_service.h>
#include <yt/yt/library/profiling/resource_tracker/resource_tracker.h>
#include <yt/yt/library/profiling/solomon/proxy.h>

#include <yt/yt/library/program/build_attributes.h>
#include <yt/yt/library/program/helpers.h>
#include <yt/yt/library/program/program.h>
#include <yt/yt/library/program/program_config_mixin.h>
#include <yt/yt/library/program/program_pdeathsig_mixin.h>
#include <yt/yt/library/program/program_setsid_mixin.h>

#include <yt/yt/library/tracing/jaeger/config.h>

#include <yt/yt/library/tvm/service/tvm_manager.h>
#include <yt/yt/library/tvm/service/tvm_service.h>

#include <yt/yt/core/bus/server.h>

#include <yt/yt/core/bus/tcp/config.h>
#include <yt/yt/core/bus/tcp/server.h>

#include <yt/yt/core/http/client.h>
#include <yt/yt/core/http/server.h>

#include <yt/yt/core/https/client.h>
#include <yt/yt/core/https/config.h>

#include <yt/yt/core/concurrency/action_queue.h>
#include <yt/yt/core/concurrency/fair_share_action_queue.h>
#include <yt/yt/core/concurrency/fair_share_thread_pool.h>
#include <yt/yt/core/concurrency/thread_pool.h>
#include <yt/yt/core/concurrency/thread_pool_poller.h>

#include <yt/yt/core/logging/config.h>

#include <yt/yt/core/misc/backoff_strategy.h>
#include <yt/yt/core/misc/proc.h>
#include <yt/yt/core/misc/ref_counted_tracker.h>
#include <yt/yt/core/misc/ref_counted_tracker_statistics_producer.h>

#include <yt/yt/core/net/local_address.h>

#include <yt/yt/core/rpc/authenticator.h>
#include <yt/yt/core/rpc/bus/channel.h>
#include <yt/yt/core/rpc/bus/server.h>
#include <yt/yt/core/rpc/grpc/config.h>
#include <yt/yt/core/rpc/retrying_channel.h>
#include <yt/yt/core/rpc/server.h>

#include <yt/yt/core/ypath/helpers.h>

#include <yt/yt/core/ytree/fluent.h>
#include <yt/yt/core/ytree/virtual.h>
#include <yt/yt/core/ytree/ypath_client.h>

#include <library/cpp/yt/mlock/mlock.h>
#include <library/cpp/yt/phdr_cache/phdr_cache.h>

#include <util/string/cast.h>
#include <util/string/split.h>

#include <util/system/env.h>

#include <cstdlib>

namespace NYT::NFlow {

using namespace NConcurrency;
using namespace NCoreDump;
using namespace NLogging;
using namespace NMonitoring;
using namespace NOrchid;
using namespace NTracing;
using namespace NYPath;
using namespace NYson;
using namespace NYTree;

////////////////////////////////////////////////////////////////////////////////

constinit const auto Logger = NodeLogger;

constexpr auto& JaegerCollectorAddressSuffix = NInternalUrls::JaegerCollectorAddressSuffix;

////////////////////////////////////////////////////////////////////////////////

//! Parsed once at startup: the leadership publication must never fail on a malformed value, since
//! it runs in a fiber that owns the already published leadership.
bool ParseSkipLeaderProxyConfirmation()
{
    auto value = GetEnv(TString(NController::SkipLeaderProxyConfirmationEnvVarName), "0");
    bool result = false;
    if (!TryFromString(value, result)) {
        THROW_ERROR_EXCEPTION("Cannot parse environment variable %v as a boolean",
            NController::SkipLeaderProxyConfirmationEnvVarName)
            .With("Value", value);
    }
    return result;
}

////////////////////////////////////////////////////////////////////////////////

class TFlowNodeProgram final
    : public virtual TProgram
    , public TProgramPdeathsigMixin
    , public TProgramSetsidMixin
    , public TProgramConfigMixin<TFlowNodeConfig>
{
public:
    TFlowNodeProgram()
        : TProgramPdeathsigMixin(Opts_)
        , TProgramSetsidMixin(Opts_)
        , TProgramConfigMixin(Opts_)
    { }

protected:
    void DoRun() override
    {
        try {
            DoRunNode();
        } catch (const std::exception& ex) {
            auto error = TError(ex);
            YT_TLOG_ERROR("Flow node failed")
                .With(error);
            THROW_ERROR_EXCEPTION("Flow node failed").With(error);
        }
    }

private:
    EFlowRunMode Mode_ = {};
    TFlowNodeConfigPtr Config_;
    NYTree::INodePtr ConfigNode_;
    TNodeInfoPtr NodeInfo_;
    //! Whether the config gives the bus server its own certificate and key; otherwise a controller
    //! serves TLS with its incarnation certificate.
    bool BusServerHasConfiguredTlsMaterial_ = false;
    //! Equals #Config_->BusServer unless a controller adds its incarnation certificate, whose private
    //! key must stay out of #Config_.
    NBus::NTcp::TBusServerConfigPtr BusServerConfig_;

    TRichYPath PipelinePath_;
    NMonitoring::IMonitoringManagerPtr MonitoringManager_;
    NYTree::IMapNodePtr OrchidRoot_;
    IStatusProfilerPtr ControllerStatusProfiler_;
    IStatusProfilerPtr WorkerStatusProfiler_;
    NConcurrency::IEnumIndexedFairShareActionQueuePtr<NController::EControlQueue> ControlQueue_;

    NBus::IBusServerPtr BusServer_;
    NRpc::IServerPtr RpcServer_;
    NConcurrency::IPollerPtr HttpPoller_;
    NHttp::IServerPtr HttpServer_;
    NHttp::IClientPtr HttpClient_;
    NHttp::IClientPtr HttpsClient_;
    NHttp::IClientPtr FileProviderHttpClient_;

    NProfiling::TSolomonProxyPtr SolomonProxy_;

    IPipelineAuthenticatorPtr PipelineAuthenticator_;

    ICommonYTConnectorPtr CommonYTConnector_;

    NController::IYTConnectorPtr ControllerYTConnector_;
    NController::IWorkerTrackerPtr WorkerTracker_;
    NConcurrency::IFairShareThreadPoolPtr ControllerThreadPool_;
    NController::IPersistedStateManagerPtr PersistedStateManager_;
    NController::IThrottlerHostPtr ThrottlerHost_;
    NController::IControllerPtr Controller_;
    NController::IFlowExecutorPtr FlowExecutor_;

    NRpc::IChannelFactoryPtr ChannelFactory_;
    IJobDirectoryPtr JobDirectory_;
    NWorker::IInputManagerPtr InputManager_;
    NConcurrency::IThreadPoolPtr MessageServiceThreadPool_;
    NWorker::IMessageDistributorPtr MessageDistributor_;
    NConcurrency::TActionQueuePtr FileStorageActionQueue_;
    NFileStorage::IFileStoragePtr FileStorage_;
    NWorker::IJobTrackerPtr JobTracker_;
    NWorker::IControllerConnectorPtr ControllerConnector_;

private:
    static void PatchLogManagerConfig(
        TFlowNodeConfigPtr config,
        TRichYPath pipelinePath,
        EFlowRunMode mode)
    {
        if (!Any(mode & EFlowRunMode::Controller)) {
            return;
        }

        static const std::string QueueWriterName = "ControllerLogWriter";
        static const std::string JobtruckWriterName = "JobtruckLogWriter";
        static const std::string PublicControllerCategory = "PublicFlowController";

        auto logManagerConfig = config->GetSingletonConfig<TLogManagerConfig>();
        EmplaceOrCrash(logManagerConfig->Writers, QueueWriterName, GetQueueLogWriterConfig(pipelinePath));
        EmplaceOrCrash(logManagerConfig->Writers, JobtruckWriterName, GetJobtruckLogWriterConfig(pipelinePath));

        auto ruleConfig = New<TRuleConfig>();
        ruleConfig->IncludeCategories = THashSet<std::string>({PublicControllerCategory});
        ruleConfig->Writers = {QueueWriterName, JobtruckWriterName};
        ruleConfig->MinLevel = ELogLevel::Info;
        logManagerConfig->Rules.push_back(ruleConfig);
    }

    void DoRunNode()
    {
        // Unconditional configuring.
        ::TThread::SetCurrentThreadName("FlowMain");

        ConfigureUids();
        ConfigureIgnoreSigpipe();
        ConfigureCrashHandler();
        ConfigureExitZeroOnSigterm();
        ConfigureAllocator({
            .SnapshotUpdatePeriod = TDuration::Seconds(5),
        });
        MlockFileMappings();
        RunMixinCallbacks();

        TErrorCodicils::Initialize();
        RegisterQueueLogWriterFactory();
        RegisterJobtruckLogWriterFactory();

        // Config-dependent configuring.
        Mode_ = ParseMode();

        auto config = GetConfigNode();
        if (const char* overridesEnvValue = std::getenv("YT_FLOW_CONFIG")) {
            config = PatchNode(config, ConvertToNode(NYson::TYsonString(TStringBuf(overridesEnvValue))));
        }
        Config_ = ConvertTo<TFlowNodeConfigPtr>(config);
        // YT ports override fixed ports on shared-network hosts: 0/1 serve the node and 2/3
        // serve companion RPC/monitoring. Missing port 3 disables only companion metrics and profiling.
        if (const char* port0Env = std::getenv("YT_PORT_0")) {
            int rpcPort = FromString<int>(port0Env);
            Config_->RpcPort = rpcPort;
            Config_->BusServer->Port = rpcPort;
        }
        if (const char* port1Env = std::getenv("YT_PORT_1")) {
            Config_->MonitoringPort = FromString<int>(port1Env);
        }
        if (const char* port2Env = std::getenv("YT_PORT_2")) {
            // Companion is optional in YSON, so create it on demand.
            if (!Config_->Companion) {
                Config_->Companion = New<NCompanion::TCompanionConfig>();
            }
            Config_->Companion->Port = FromString<int>(port2Env);
        }
        if (const char* port3Env = std::getenv("YT_PORT_3")) {
            if (!Config_->Companion) {
                Config_->Companion = New<NCompanion::TCompanionConfig>();
            }
            Config_->Companion->MonitoringPort = FromString<int>(port3Env);
        }
        ConfigNode_ = ConvertToNode(Config_);

        SetupCrashRecording(Format("port%v", Config_->RpcPort));

        if (Config_->EnablePhdrCache) {
            EnablePhdrCache();
        }

        PipelinePath_ = Config_->Path;
        PipelinePath_.SetCluster(Config_->ClusterUrl);

        PatchLogManagerConfig(Config_, PipelinePath_, Mode_);

        ConfigureSingletons(Config_); // Notice: will be configured again later.

        MaybeLogSlowBuild(Logger());

        if (Config_->AbortOnUnrecognizedOptions) {
            AbortOnUnrecognizedOptions(Logger(), Config_);
        } else {
            WarnForUnrecognizedOptions(Logger(), Config_);
        }

        NodeInfo_ = GetNodeInfo(Config_, Logger());
        NNet::SetLocalHostName(NodeInfo_->Name);

        BusServerHasConfiguredTlsMaterial_ = Config_->BusServer->CertificateChain && Config_->BusServer->PrivateKey;
        BusServerConfig_ = Any(Mode_ & EFlowRunMode::Controller)
            ? CreateBusServerConfigWithIncarnationCertificate(NodeInfo_.Get(), Config_->BusServer, Logger())
            : Config_->BusServer;

        if (NodeInfo_->VcpuFactor.has_value()) {
            NProfiling::TResourceTracker::SetCpuToVCpuFactor(*NodeInfo_->VcpuFactor);
        }

        if (Config_->EnablePortoResourceTracker) {
            TryEnablePortoResourceTracker(NodeInfo_->VcpuFactor, Logger());
        }

        TryExportNetworkBandwidthGuarantee();

        ControlQueue_ = NConcurrency::CreateEnumIndexedFairShareActionQueue<NController::EControlQueue>("Control");

        // Switch to running in fiber.
        WaitFor(
            BIND(&TFlowNodeProgram::DoRunNodeInFiber, MakeWeak(this))
                .AsyncVia(ControlQueue_->GetInvoker(NController::EControlQueue::Default))
                .Run())
            .ThrowOnError();

        Sleep(TDuration::Max());
    }

    void DoRunNodeInFiber()
    {
        Prepare();

        if (Any(Mode_ & EFlowRunMode::Worker)) {
            PrepareWorker();
        }
        if (Any(Mode_ & EFlowRunMode::Controller)) {
            PrepareController();
        }

        YT_TLOG_INFO("Listening for HTTP requests")
            .With("Port", Config_->MonitoringPort);
        HttpServer_->Start();

        YT_TLOG_INFO("Listening for RPC requests")
            .With("Port", Config_->RpcPort);
        RpcServer_->Configure(Config_->RpcServer);
        RpcServer_->Start();

        // Start the connector after all preparations to guarantee that
        // SubscribeLeadingStarted callbacks are initialized before the Controller election.
        if (ControllerYTConnector_) {
            YT_TLOG_INFO("Starting Controller-to-YT connector");
            ControllerYTConnector_->Start();
        }
    }

    void Prepare()
    {
        BusServer_ = NBus::NTcp::CreateBusServer(BusServerConfig_);
        RpcServer_ = NRpc::NBus::CreateBusServer(BusServer_);
        HttpPoller_ = CreateThreadPoolPoller(Config_->HttpPollerThreads, "HttpPoller");
        HttpServer_ = NHttp::CreateServer(Config_->CreateMonitoringHttpServerConfig(), HttpPoller_);
        HttpClient_ = NHttp::CreateClient(Config_->HttpClientConfig, HttpPoller_);
        HttpsClient_ = NHttps::CreateClient(Config_->HttpsClientConfig, HttpPoller_);
        auto fileProviderHttpClientConfig = CloneYsonStruct(Config_->HttpsClientConfig);
        fileProviderHttpClientConfig->AllowHttp = true;
        FileProviderHttpClient_ = NHttps::CreateClient(fileProviderHttpClientConfig, HttpPoller_);

        Config_->SolomonExporter->InstanceTags["pipeline_path"] = Config_->Path;
        Config_->SolomonExporter->InstanceTags["pipeline_cluster"] = Config_->ClusterUrl;
        NMonitoring::Initialize(
            HttpServer_,
            Config_->SolomonExporter,
            &MonitoringManager_,
            &OrchidRoot_);

        // Combined sensors endpoint (this node + embedded companion, when present).
        // Uses a dedicated prefix because the exporter already owns "/solomon/sensors".
        SolomonProxy_ = New<NProfiling::TSolomonProxy>(Config_->SolomonProxy, HttpPoller_);
        SolomonProxy_->Register("/solomon_proxy", HttpServer_);
        // Only workers with an enabled exporter advertise companion metrics. Vanilla SDKs
        // without a |/metrics| endpoint leave the companion monitoring port unset.
        auto companionMonitoringPort =
            Any(Mode_ & EFlowRunMode::Worker) && Config_->Companion && Config_->SolomonExporter->Enable
            ? Config_->Companion->MonitoringPort
            : 0;
        SolomonProxy_->RegisterEndpointProvider(New<TFlowEndpointProvider>(
            Config_->MonitoringPort,
            companionMonitoringPort));

        SetNodeByYPath(
            OrchidRoot_,
            "/config",
            CreateVirtualNode(ConfigNode_));

        SetNodeByYPath(
            OrchidRoot_,
            "/config_schema",
            CreateVirtualNode(IYPathService::FromProducer(BIND([config = Config_] (IYsonConsumer* consumer) {
                config->WriteSchema(consumer);
            }))));

        SetNodeByYPath(
            OrchidRoot_,
            "/node_info",
            CreateVirtualNode(ConvertToNode(NodeInfo_)));

        SetNodeByYPath(
            OrchidRoot_,
            "/backtraces",
            CreateVirtualNode(CreateBacktraceYPathService()));

        if (Config_->Companion || Any(Mode_ & EFlowRunMode::Worker)) {
            ForceYPath(OrchidRoot_, "/companion/jfr");
            SetNodeByYPath(
                OrchidRoot_,
                "/companion/jfr",
                CreateVirtualNode(
                    IYPathService::FromProducer(
                        BIND([port = Config_->Companion ? Config_->Companion->Port : 0] (IYsonConsumer* consumer) {
                            auto proxy = NCompanion::TCompanionManager::CreateLoadedCompanionProxy(port);
                            auto req = proxy.GetJfr();
                            auto rsp = WaitFor(req->Invoke()).ValueOrThrow();

                            if (rsp->status() == NProto::NCompanion::RS_OK && rsp->has_jfr_data()) {
                                // clang-format off
                                BuildYsonFluently(consumer)
                                    .BeginMap()
                                        .Item("data").Value(TStringBuf(rsp->jfr_data()))
                                    .EndMap();
                                // clang-format on
                            } else {
                                auto errorMessage = rsp->has_error_message()
                                    ? rsp->error_message()
                                    : "Unknown error";
                                // clang-format off
                                BuildYsonFluently(consumer)
                                    .BeginMap()
                                        .Item("error").Value(errorMessage)
                                    .EndMap();
                                // clang-format on
                            }
                        }))));
        }

        SetBuildAttributes(
            OrchidRoot_,
            "flow_node");

        RegisterAdminHttpHandlers(HttpServer_);

        if (Any(Mode_ & EFlowRunMode::Worker) && Config_->Companion && Config_->Companion->MonitoringPort != 0) {
            RegisterCompanionProfilingProxy(
                HttpServer_,
                Config_->HttpClientConfig,
                HttpPoller_,
                Config_->Companion->MonitoringPort);
        }

        auto clientsCacheConfig = CloneYsonStruct(Config_->ClientsCache);
        if (!clientsCacheConfig->DefaultConnection->ProxyRole.has_value()) {
            clientsCacheConfig->DefaultConnection->ProxyRole = Config_->ProxyRole;
        }

        PipelineAuthenticator_ = CreatePipelineAuthenticator(
            PipelinePath_,
            Config_->ProxyRole,
            Config_->Tvm,
            HttpsClient_,
            Config_->Authenticator,
            NodeInfo_,
            clientsCacheConfig);

        RpcServer_->RegisterService(CreateAdminService(
            ControlQueue_->GetInvoker(NController::EControlQueue::Default),
            PipelineAuthenticator_->CreateSelfRpcAuthenticator()));
        RpcServer_->RegisterService(CreateOrchidService(
            OrchidRoot_,
            ControlQueue_->GetInvoker(NController::EControlQueue::Default),
            PipelineAuthenticator_->CreateSelfRpcAuthenticator()));

        auto clientsCache = CreateRootClientsCache({
            .PipelinePath = PipelinePath_,
            .ClientsCacheConfig = clientsCacheConfig,
            .ProxyRole = Config_->ProxyRole,
            .ClientOptions = PipelineAuthenticator_->GetClientOptions(),
            .Parameters = Config_->ClientsCacheFactory,
        });
        CommonYTConnector_ = CreateCommonYTConnector(clientsCache, PipelinePath_);
        SetQueueLogWriterClient(CommonYTConnector_->GetClient());

        // Singletons full reconfiguring.
        auto patchedSingletonsConfig = CloneYsonStruct<TSingletonsConfig>(Config_);
        if (auto tracerConfig = GetTracerConfig(Config_, PipelineAuthenticator_, CommonYTConnector_)) {
            patchedSingletonsConfig->SetSingletonConfig(tracerConfig);
        }
        TSingletonManager::Configure(patchedSingletonsConfig);

        SetNodeByYPath(
            OrchidRoot_,
            "/status_profiler",
            CreateVirtualNode(
                IYPathService::FromProducer(BIND([this] (IYsonConsumer* consumer) {
                    THashMap<std::string, TError> errors;
                    if (ControllerStatusProfiler_) {
                        errors = ControllerStatusProfiler_->GetStatus().Errors;
                    }
                    if (WorkerStatusProfiler_) {
                        auto workerErrors = WorkerStatusProfiler_->GetStatus().Errors;
                        errors.insert(workerErrors.begin(), workerErrors.end());
                    }
                    // clang-format off
                    BuildYsonFluently(consumer)
                        .BeginMap()
                            .Item("errors").Value(errors)
                        .EndMap();
                    // clang-format on
                }))));
    }

    void PrepareWorker()
    {
        ChannelFactory_ = NRpc::NBus::CreateTcpBusChannelFactory(Config_->Worker->Bus);

        WorkerStatusProfiler_ = CreateStatusProfiler(
            ControlQueue_->GetInvoker(NController::EControlQueue::Default),
            NWorker::WorkerLogger(),
            {},
            NWorker::WorkerProfiler());

        FileStorageActionQueue_ = New<TActionQueue>("FileStorage");
        if (Config_->Worker->FileStorage) {
            FileStorage_ = WaitFor(BIND([
                config = Config_->Worker->FileStorage,
                invoker = FileStorageActionQueue_->GetInvoker(),
                statusProfiler = WorkerStatusProfiler_
            ] {
                return NWorker::CreateWorkerFileStorage(
                    config,
                    invoker,
                    NWorker::WorkerLogger().WithTag("Component", "FileStorage"),
                    NWorker::WorkerProfiler().WithPrefix("/file_storage"),
                    statusProfiler->WithPrefix("/file_storage"));
            })
                    .AsyncVia(FileStorageActionQueue_->GetInvoker())
                    .Run())
                .ValueOrThrow();
        } else {
            FileStorage_ = NWorker::CreateThrowingFileStorage();
        }

        const auto converterCache = CreatePayloadConverterCache(CreateFastColumnEvaluatorCache());

        const auto streamSpecStorage = New<TStreamSpecStorage>(converterCache);

        JobDirectory_ = CreateJobDirectory(converterCache, NWorker::WorkerLogger());

        InputManager_ = NWorker::CreateInputManager();

        PrepareCompanion();

        MessageDistributor_ = NWorker::CreateMessageDistributor(
            JobDirectory_,
            PipelineAuthenticator_->CreateSelfCredentialsInjectingChannelFactory(ChannelFactory_),
            streamSpecStorage);

        auto workerGroups = GetWorkerGroups();
        auto workerCapabilities = GetWorkerCapabilities();

        MessageServiceThreadPool_ = NConcurrency::CreateThreadPool(Config_->Worker->MessageServiceThreads, "MsgService");

        auto jobTrackerContext = New<NWorker::TJobTrackerContext>();
        jobTrackerContext->StateCacheConfig = Config_->Worker->StateCache;
        jobTrackerContext->WorkerNodeInfo = NodeInfo_;
        jobTrackerContext->Capabilities = workerCapabilities;
        jobTrackerContext->ClientsCache = CommonYTConnector_->GetClientsCache();
        jobTrackerContext->PipelinePath = Config_->Path;
        jobTrackerContext->PipelinePath.SetCluster(Config_->ClusterUrl);
        jobTrackerContext->ControlInvoker = ControlQueue_->GetInvoker(NController::EControlQueue::Default);
        jobTrackerContext->InputBufferPoolInvoker = MessageServiceThreadPool_->GetInvoker();
        jobTrackerContext->MessageDistributor = MessageDistributor_;
        jobTrackerContext->InputManager = InputManager_;
        jobTrackerContext->PipelineAuthenticator = PipelineAuthenticator_;
        jobTrackerContext->StreamSpecStorage = streamSpecStorage;
        jobTrackerContext->JobDirectory = JobDirectory_;
        jobTrackerContext->ClockClusterTag = GetFlowTablesCellTag();
        jobTrackerContext->HttpClient = HttpClient_;
        jobTrackerContext->HttpsClient = HttpsClient_;
        jobTrackerContext->Poller = HttpPoller_;
        jobTrackerContext->StatusProfiler = WorkerStatusProfiler_;
        for (const auto& group : workerGroups) {
            jobTrackerContext->WorkerGroups.push_back(TWorkerGroupId(group));
        }
        jobTrackerContext->FileStorage = FileStorage_;
        ControllerConnector_ = NWorker::CreateControllerConnector(
            NodeInfo_,
            workerGroups,
            workerCapabilities,
            CommonYTConnector_,
            ControlQueue_->GetInvoker(NController::EControlQueue::Default),
            PipelineAuthenticator_->CreateSelfCredentialsInjectingChannelFactory(ChannelFactory_),
            MessageDistributor_,
            JobDirectory_,
            streamSpecStorage,
            Config_->IgnoreSingletonsDynamicConfig,
            WorkerStatusProfiler_,
            Config_->Worker->InitialControllerConnector);
        jobTrackerContext->ControllerChannel = ControllerConnector_->GetControllerChannel();
        jobTrackerContext->ThrottlerFactory = NDistributedThrottler::CreateWorkerThrottlerFactory(
            New<TDynamicPipelineSpec>()->Throttlers,
            jobTrackerContext->ControllerChannel,
            NWorker::WorkerProfiler().WithPrefix("/distributed_throttler").WithMemOnly());
        JobTracker_ = NWorker::CreateJobTracker(jobTrackerContext);
        ControllerConnector_->Initialize(JobTracker_);

        SetNodeByYPath(
            OrchidRoot_,
            "/worker",
            CreateVirtualNode(ControllerConnector_->CreateOrchidService()->Via(ControlQueue_->GetInvoker(NController::EControlQueue::StaticOrchid))));

        SetNodeByYPath(
            OrchidRoot_,
            "/job_tracker",
            CreateVirtualNode(JobTracker_->CreateOrchidService()->Via(ControlQueue_->GetInvoker(NController::EControlQueue::StaticOrchid))));

        RpcServer_->RegisterService(NWorker::CreateMessageService(
            InputManager_,
            PipelineAuthenticator_->CreateSelfRpcAuthenticator(),
            streamSpecStorage,
            MessageServiceThreadPool_->GetInvoker()));
    }

    void PrepareController()
    {
        ChannelFactory_ = NRpc::NBus::CreateTcpBusChannelFactory(Config_->Controller->Bus);
        ControllerYTConnector_ = CreateYTConnector(
            Config_->Controller,
            NodeInfo_,
            CommonYTConnector_,
            ControlQueue_,
            ParseSkipLeaderProxyConfirmation(),
            /*busServerHasTlsMaterial*/ BusServerHasConfiguredTlsMaterial_);

        ControllerStatusProfiler_ = CreateStatusProfiler(
            ControlQueue_->GetInvoker(NController::EControlQueue::Default),
            NController::PublicControllerLogger(),
            {},
            NController::ControllerProfiler());
        SetJobtruckLogWriterContext(
            CommonYTConnector_->GetClient(),
            NodeInfo_,
            ControllerStatusProfiler_->ErrorState("/jobtruck_log_writer"));

        WorkerTracker_ = CreateWorkerTracker(ControlQueue_, ControllerYTConnector_, NodeInfo_);
        ControllerThreadPool_ = NConcurrency::CreateFairShareThreadPool(Config_->Controller->ControllerThreads, "Controller");
        PersistedStateManager_ = NController::CreatePersistedStateManager(ControllerYTConnector_, Config_->Controller->PersistedStateManager);
        ThrottlerHost_ = NController::CreateThrottlerHost(
            ControllerThreadPool_->GetInvoker("DistributedThrottler"),
            ControllerYTConnector_->GetPipelinePath());
        Controller_ = CreateController(
            Config_->Controller,
            NodeInfo_,
            WorkerTracker_,
            ThrottlerHost_,
            ControllerThreadPool_->GetInvoker("Scheduler"),
            ControllerYTConnector_,
            PersistedStateManager_,
            PipelineAuthenticator_,
            FileProviderHttpClient_,
            Config_->IgnoreSingletonsDynamicConfig,
            GetFlowTablesCellTag(),
            ControllerStatusProfiler_);
        FlowExecutor_ = CreateFlowExecutor(
            Controller_,
            PersistedStateManager_,
            ControllerYTConnector_,
            Config_->Controller->ControllerService,
            OrchidRoot_,
            ControllerStatusProfiler_,
            ControllerThreadPool_->GetInvoker("FlowExecutor"),
            HttpClient_,
            ChannelFactory_,
            PipelineAuthenticator_);
        WorkerTracker_->Initialize();
        Controller_->Initialize();

        RpcServer_->RegisterService(CreateWorkerTrackerService(
            Controller_,
            WorkerTracker_,
            ControllerThreadPool_->GetInvoker("WorkerTrackerService"),
            ChannelFactory_,
            PipelineAuthenticator_));
        RpcServer_->RegisterService(CreateControllerService(
            FlowExecutor_,
            PipelineAuthenticator_->CreateYTControllerRpcAuthenticator(),
            ControlQueue_->GetInvoker(NController::EControlQueue::Admin)));
        RpcServer_->RegisterService(ThrottlerHost_->GetRpcService());
    }

    //! Publishes companion parameters into the companion singleton state.
    //! Must be called before CreateJobTracker().
    void PrepareCompanion()
    {
        auto config = Config_->Companion ? Config_->Companion : New<NCompanion::TCompanionConfig>();
        NCompanion::SetCompanionExecutionConfig(
            NCompanion::BuildCompanionExecutionConfig(
                config,
                Config_->ClusterUrl,
                Config_->Path,
                Config_->SolomonExporter));
    }

    EFlowRunMode ParseMode()
    {
        auto rawModeStr = TStringBuf(std::getenv(FlowModeEnvVarName.data()));
        try {
            // Modes are typically separated with "plus" rather than "pipe".
            // Also, let's make parsing case-insensitive.
            std::string modeStr;
            for (auto ch : rawModeStr) {
                if (ch == '+') {
                    ch = '|';
                }
                modeStr.push_back(tolower(ch));
            }
            return ParseEnum<EFlowRunMode>(modeStr);
        } catch (const std::exception& ex) {
            THROW_ERROR_EXCEPTION("Error parsing %Qv variable",
                FlowModeEnvVarName)
                .With(ex);
        }
    }

    std::vector<std::string> GetWorkerGroups() const
    {
        const char* envName = "YT_FLOW_WORKER_GROUPS";
        TStringBuf envValue = std::getenv(envName);
        std::vector<std::string> groups;
        StringSplitter(envValue).Split(',').SkipEmpty().Collect(&groups);
        return groups;
    }

    THashMap<std::string, ssize_t> GetWorkerCapabilities() const
    {
        const char* envName = "YT_FLOW_WORKER_CAPABILITIES";
        TStringBuf envValue = std::getenv(envName);
        THashMap<std::string, ssize_t> capabilities;

        std::vector<TStringBuf> pairs;
        StringSplitter(envValue).Split(',').SkipEmpty().Collect(&pairs);

        for (const auto& pair : pairs) {
            std::vector<TStringBuf> keyValue;
            StringSplitter(pair).SplitBySet(" \t:=").SkipEmpty().Collect(&keyValue);
            if (keyValue.size() == 2) {
                try {
                    auto value = FromString<ssize_t>(keyValue[1]);
                    capabilities[std::string(keyValue[0])] = value;
                } catch (...) {
                    YT_TLOG_FATAL("Failed to parse worker capability value")
                        .With("EnvVar", envName)
                        .With("Pair", pair)
                        .With("Key", keyValue[0])
                        .With("Value", keyValue[1])
                        .With(TError(std::string(CurrentExceptionMessage()), TError::DisableFormat));
                }
            } else if (keyValue.size() == 1) {
                // Treat "key1,key2,key3" as "key1:0,key2:0,key3:0".
                capabilities[std::string(keyValue[0])] = 0;
            } else {
                YT_TLOG_FATAL("Malformed worker capability entry")
                    .With("EnvVar", envName)
                    .With("Pair", pair);
            }
        }

        return capabilities;
    }

    NObjectClient::TCellTag GetFlowTablesCellTag()
    {
        TExponentialBackoffOptions backoffOptions;
        backoffOptions.InvocationCount = std::numeric_limits<decltype(backoffOptions.InvocationCount)>::max();
        backoffOptions.MaxBackoff = TDuration::Minutes(5);
        TBackoffStrategy backoffStrategy(backoffOptions);

        while (true) {
            try {
                auto bundleInfo = WaitFor(CommonYTConnector_->GetFlowTablesBundle()).ValueOrThrow();
                YT_TLOG_INFO("Found flow tables bundle clock cluster tag")
                    .With("Bundle", bundleInfo.Bundle)
                    .With("ClockClusterTag", bundleInfo.ClockClusterTag);
                return bundleInfo.ClockClusterTag.value_or(NObjectClient::InvalidCellTag);
            } catch (const TErrorException& ex) {
                backoffStrategy.Next();
                YT_TLOG_ERROR("Unable to confirm bundles clock cell tag")
                    .With("Attempt", backoffStrategy.GetInvocationIndex() - 1)
                    .With("RetryAfter", backoffStrategy.GetBackoff())
                    .With(ex);
                TDelayedExecutor::WaitForDuration(backoffStrategy.GetBackoff());
            }
        }
    }

    static TPipelineAttributes GetPipelineAttributes(ICommonYTConnectorPtr ytConnector)
    {
        TExponentialBackoffOptions backoffOptions;
        backoffOptions.InvocationCount = std::numeric_limits<decltype(backoffOptions.InvocationCount)>::max();
        backoffOptions.MaxBackoff = TDuration::Minutes(5);
        TBackoffStrategy backoffStrategy(backoffOptions);

        while (true) {
            try {
                return WaitFor(ytConnector->GetPipelineAttributes()).ValueOrThrow();
            } catch (const TErrorException& ex) {
                backoffStrategy.Next();
                YT_TLOG_ERROR("Unable to get pipeline attributes")
                    .With("Attempt", backoffStrategy.GetInvocationIndex() - 1)
                    .With("RetryAfter", backoffStrategy.GetBackoff())
                    .With(ex);
                TDelayedExecutor::WaitForDuration(backoffStrategy.GetBackoff());
            }
        }
    }

    TJaegerTracerConfigPtr GetTracerConfig(TFlowNodeConfigPtr config, IPipelineAuthenticatorPtr authenticator, ICommonYTConnectorPtr ytConnector)
    {
        auto globalTvmService = NAuth::TTvmManager::Get()->TryGetTvmService();
        NAuth::ITvmServicePtr tvmService = globalTvmService;
        if (!tvmService) {
            tvmService = authenticator->GetTvmService();
        }

        if (!tvmService) {
            YT_TLOG_INFO("Tracing can not be automatically configured, because TVM is not configured");
            return nullptr; // If tvm is not configured, tracer can not be initialized.
        }

        auto pipelineYTAttributes = GetPipelineAttributes(ytConnector);

        auto tracerConfig = CloneYsonStruct(config->GetSingletonConfig<TJaegerTracerConfig>());

        YT_VERIFY(!tracerConfig->TvmService, "Must be nullptr. It is checked in TFlowNodeConfig postprocessor");

        if (!globalTvmService) {
            tracerConfig->TvmService = CloneYsonStruct(tvmService->GetConfig());
        }

        if (!tracerConfig->ServiceName.has_value() && !pipelineYTAttributes.MonitoringCluster.empty()) {
            tracerConfig->ServiceName = pipelineYTAttributes.MonitoringCluster;
        }
        if (!tracerConfig->CollectorChannelConfig) {
            tracerConfig->CollectorChannelConfig = New<NRpc::NGrpc::TChannelConfig>();
        }
        if (tracerConfig->CollectorChannelConfig->Address.empty() && !JaegerCollectorAddressSuffix.empty() && !pipelineYTAttributes.MonitoringProject.empty()) {
            tracerConfig->CollectorChannelConfig->Address = Format("%v%v", pipelineYTAttributes.MonitoringProject, JaegerCollectorAddressSuffix);
        }
        return tracerConfig;
    }
};

////////////////////////////////////////////////////////////////////////////////

int RunFlowNode(int argc, const char** argv)
{
    return New<TFlowNodeProgram>()->Run(argc, argv);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow
