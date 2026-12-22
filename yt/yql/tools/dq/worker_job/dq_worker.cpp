#include "dq_worker.h"

#include "child_environment.h"

#include <yt/yql/tools/dq/job_config/job_config.h>

#include <yt/yql/providers/dq/actors/dynamic_nameserver.h>

#include <yt/yql/providers/dq/actors/yt/nodeid_assigner.h>

#include <yt/yql/providers/dq/global_worker_manager/coordination_helper.h>

#include <yt/yql/providers/dq/runtime/file_cache.h>
#include <yt/yql/providers/dq/runtime/pipe_factory_options.h>
#include <yt/yql/providers/dq/runtime/porto.h>
#include <yt/yql/providers/dq/runtime/task_runner_invoker_factory.h>

#include <yt/yql/providers/dq/service/interconnect_helpers.h>

#include <yt/yql/providers/dq/stats_collector/pool_stats_collector.h>

#include <yt/yql/providers/dq/task_runner_actor/task_runner_actor.h>

#include <yt/yt/core/net/address.h>
#include <yt/yt/core/net/config.h>

#include <contrib/ydb/library/yql/dq/actors/spilling/spilling_file.h>

#include <contrib/ydb/library/yql/providers/dq/runtime/runtime_data.h>

#include <contrib/ydb/library/yql/providers/dq/worker_manager/local_worker_manager.h>

#include <library/cpp/protobuf/util/pb_io.h>

#include <yql/essentials/utils/range_walker.h>
#include <yql/essentials/utils/yql_panic.h>

#include <yql/essentials/utils/log/log.h>
#include <yql/essentials/utils/log/tls_backend.h>

#include <yql/essentials/utils/network/bind_in_range.h>

#include <yql/essentials/utils/signals/signals.h>

#include <util/stream/file.h>

#include <util/string/type.h>

#include <util/system/env.h>
#include <util/system/execpath.h>
#include <util/system/fs.h>

using namespace NYql::NDqs;
using namespace NYql::NDq::NJobConfig;

namespace {
    template <typename TMessage>
    THolder<TMessage> ParseProtoConfig(const TString& cfgFile) {
        auto config = MakeHolder<TMessage>();
        TString configData = TFileInput(cfgFile).ReadAll();

        using ::google::protobuf::TextFormat;
        if (!TextFormat::ParseFromString(configData, config.Get())) {
            YQL_LOG(ERROR) << "Bad format of dq_vanilla_job configuration";
            return {};
        }

        return config;
    }

    static NThreading::TPromise<void> ShouldContinue = NThreading::NewPromise<void>();

    static void OnTerminate(int) {
        ShouldContinue.SetValue();
    }

}

namespace NYql::NDq::NWorker {

    void TDefaultWorkerConfigurator::ConfigureMetrics(const THolder<NYql::NProto::TLoggingConfig>& /*loggerConfig*/, const THolder<NActors::TActorSystem>& /*actorSystem*/, const NProto::TDqConfig::TYtBackend& /*backendConfig*/, const TResourceManagerOptions& /*rmOptions*/, ui32 /*nodeId*/) const {
    }

    NDq::IDqAsyncIoFactory::TPtr TDefaultWorkerConfigurator::CreateAsyncIoFactory() const {
        return MakeIntrusive<NYql::NDq::TDqAsyncIoFactory>();
    }

    void TDefaultWorkerConfigurator::OnWorkerFinish() {
    }

    TWorkerJob::TWorkerJob()
        : WorkerConfigurator(MakeHolder<TDefaultWorkerConfigurator>(TDefaultWorkerConfigurator()))
    { }

    void TWorkerJob::SetConfigFile(const TString& configFile) {
        ConfigFile = configFile;
    }

    void TWorkerJob::SetWorkerConfigurator(THolder<IWorkerConfigurator> workerConfigurator) {
        WorkerConfigurator = std::move(workerConfigurator);
    }

    void TWorkerJob::Do() {

        auto loggerConfig = MakeHolder<NYql::NProto::TLoggingConfig>();

        ui16 startPort = 0;

        auto deterministicMode = !!GetEnv("YQL_DETERMINISTIC_MODE");

        YQL_ENSURE(TryFromString<ui16>(GetEnv(NCommonJobVars::ACTOR_PORT), startPort),
                    "Invalid service config port env var empty");

        ui32 tryNodeId;
        YQL_ENSURE(TryFromString<ui32>(GetEnv(NCommonJobVars::ACTOR_NODE_ID, "0"), tryNodeId),
                    "Invalid nodeId env var");

        if (!ConfigFile.empty()) {
            loggerConfig = ParseProtoConfig<NYql::NProto::TLoggingConfig>(ConfigFile);

            for (auto& logDest : *loggerConfig->MutableLogDest()) {
                if (logDest.GetType() == NYql::NProto::TLoggingConfig::FILE) {
                    TString logFile = logDest.GetTarget() + "." + ToString(tryNodeId);
                    logDest.SetTarget(logFile);
                }
            }

            loggerConfig->SetAllComponentsLevel(NYql::NProto::TLoggingConfig::TRACE);
        } else {
            loggerConfig->SetAllComponentsLevel(NYql::NProto::TLoggingConfig::DEBUG);
        }
        NYql::NLog::InitLogger(*loggerConfig, false);
        InitSignals();

        TString fileCacheDir = GetEnv(NCommonJobVars::UDFS_PATH);
        TString ytCoordinatorStr = ReadProtoConfigText(NCommonJobVars::YT_COORDINATOR, CoordinatorConfigFile);
        TString ytBackendStr = ReadProtoConfigText(NCommonJobVars::YT_BACKEND, BackendConfigFile);

        TString operationId = GetEnv("YT_OPERATION_ID");
        TString jobId = GetEnv("YT_JOB_ID");

        TString operationSize = GetEnv(NCommonJobVars::OPERATION_SIZE);

        NProto::TDqConfig::TYtCoordinator coordinatorConfig;
        TStringInput inputStream1(ytCoordinatorStr);
        ParseFromTextFormat(inputStream1, coordinatorConfig, EParseFromTextFormatOption::AllowUnknownField);

        NProto::TDqConfig::TYtBackend backendConfig;
        TStringInput inputStream2(ytBackendStr);
        ParseFromTextFormat(inputStream2, backendConfig, EParseFromTextFormatOption::AllowUnknownField);

        ApplyTokenFromVault(coordinatorConfig, backendConfig);

        TRangeWalker<int> portWalker(startPort, startPort + 100);
        auto ports = BindInRange(portWalker);

        auto forceIPv4 = IsTrue(GetEnv(TString("YT_SECURE_VAULT_") + NCommonJobVars::YT_FORCE_IPV4, GetEnv(NCommonJobVars::YT_FORCE_IPV4, "")));

        auto addressResolverStr = GetEnv(NCommonJobVars::ADDRESS_RESOLVER_CONFIG, "");
        if (!addressResolverStr.empty()) {
            auto addressResolverConfig = NYT::NYTree::ConvertTo<NYT::NNet::TAddressResolverConfigPtr>(NYT::NYson::TYsonString(addressResolverStr));
            NYT::NNet::TAddressResolver::Get()->Configure(addressResolverConfig);
        } else if (forceIPv4) {
            // Keep the previous behavior for compatibility.
            auto config = NYT::New<NYT::NNet::TAddressResolverConfig>();
            config->EnableIPv4 = true;
            config->EnableIPv6 = false;
            NYT::NNet::TAddressResolver::Get()->Configure(config);
        }

        auto [host, ip] = NYql::NDqs::GetLocalAddress(
            coordinatorConfig.HasHostName() ? &coordinatorConfig.GetHostName() : nullptr,
            forceIPv4 ? AF_INET : AF_INET6
        );

        auto& listeningPort = ports[forceIPv4 ? 0 : 1];
        auto coordinator = CreateCoordiantionHelper(coordinatorConfig, NProto::TDqConfig::TScheduler(), "worker_node", listeningPort.Addr.GetPort(), host, ip);
        i64 cacheSize = backendConfig.HasCacheSize()
            ? backendConfig.GetCacheSize()
            : 16000000000L;
        TIntrusivePtr<IFileCache> fileCache = new TFileCache(fileCacheDir + "/cache", cacheSize);
        NFs::SymLink(fileCacheDir, "file_cache"); // COMPAT

        int capacity = backendConfig.GetWorkerCapacity()
                ? backendConfig.GetWorkerCapacity()
                : 1;

        auto pfOptions = NDq::MakePipeFactoryOptions(backendConfig);
        pfOptions.ExecPath = GetExecPath();
        pfOptions.FileCache = fileCache;

        const auto jobSandboxPath = NFs::CurrentWorkingDirectory();
        const bool enablePorto = backendConfig.GetEnablePorto() == "isolate";
        const bool useLocalLdLibraryPath = backendConfig.GetUseLocalLDLibraryPath();
        NDetail::ConfigureChildLdLibraryPath(
            &pfOptions.Env,
            useLocalLdLibraryPath,
            enablePorto,
            jobSandboxPath);
        if (useLocalLdLibraryPath) {
            if (enablePorto) {
                YQL_LOG(WARN) << "Dynamic runtime libraries from the YT job sandbox may be unavailable "
                              << "to a relocated DQ executor in Porto mode";
            } else {
                YQL_LOG(INFO) << "Using absolute YT job sandbox path as LD_LIBRARY_PATH for DQ child: "
                              << jobSandboxPath;
            }
        }

        if (deterministicMode) {
            YQL_LOG(DEBUG) << "deterministicMode On";
            pfOptions.Env["YQL_DETERMINISTIC_MODE"] = "1";
        }
        if (backendConfig.HasEnforceRegexpProbabilityFail()) {
            pfOptions.Env["YQL_RE2_REGEXP_PROBABILITY_FAIL"] = TString(std::to_string(backendConfig.GetEnforceRegexpProbabilityFail()));
        } else {
            pfOptions.Env["YQL_RE2_REGEXP_PROBABILITY_FAIL"] = "0";
        }
        if (backendConfig.GetEnforceJobUtc()) {
            pfOptions.Env["TZ"] = "UTC0";
        }
        if (auto certFile = TryGetEnv("SSL_CERT_FILE")) {
            pfOptions.Env["SSL_CERT_FILE"] = *certFile;
        }
        const bool useLocalReads = backendConfig.GetUseLocalJobProxyForTableReads();
        const bool useLocalWrites = backendConfig.GetUseLocalJobProxyForTableWrites();
        pfOptions.Env["YQL_YT_USE_LOCAL_JOB_PROXY_FOR_TABLE_READS"] = useLocalReads ? "true" : "false";
        pfOptions.Env["YQL_YT_USE_LOCAL_JOB_PROXY_FOR_TABLE_WRITES"] = useLocalWrites ? "true" : "false";

        if (useLocalReads || useLocalWrites) {
            pfOptions.Env["YQL_YT_JOB_PROXY_ADDRESS"] = backendConfig.GetProxyAddress();
        }
        pfOptions.LocalJobProxy = NTaskRunnerProxy::ConfigureChildLocalJobProxy(
            &pfOptions.Env,
            useLocalReads || useLocalWrites,
            backendConfig.GetProxyAddress(),
            GetEnv("YT_JOB_PROXY_SOCKET_PATH"));
        if (backendConfig.GetEnforceJobYtIsolation()) {
            pfOptions.Env["YT_ALLOW_HTTP_REQUESTS_TO_YT_FROM_JOB"] = "0";
            pfOptions.Env["YT_FORBID_REQUESTS_FROM_JOB"] = "1";
        }
        pfOptions.MaxProcesses = capacity*1.5;
        const auto portoCtlToWatch = NDq::PrepareTaskRunnerPorto(
            backendConfig, fileCacheDir, &pfOptions);

        TResourceManagerOptions rmOptions;
        rmOptions.YtBackend = backendConfig;
        rmOptions.FileCache = fileCache;
        rmOptions.TmpDir =  fileCacheDir + "/tmp";
        rmOptions.DieOnFileAbsence = portoCtlToWatch;

        Cerr << host + ":" + ip << Endl;

        THashMap<TString, TString> attributes;
        attributes[NCommonAttrs::OPERATIONID_ATTR] = operationId;
        attributes[NCommonAttrs::OPERATIONSIZE_ATTR] = operationSize;
        attributes[NCommonAttrs::JOBID_ATTR] = jobId;
        attributes[NCommonAttrs::CLUSTERNAME_ATTR] = backendConfig.GetClusterName();

        auto nodeIdOpt = (tryNodeId == 0)
            ? TMaybe<ui32>()
            : TMaybe<ui32>(tryNodeId);
        auto nodeId = coordinator->GetNodeId(
            nodeIdOpt,
            {},
            static_cast<ui32>(NDqs::ENodeIdLimits::MinWorkerNodeId),
            static_cast<ui32>(NDqs::ENodeIdLimits::MaxWorkerNodeId),
            attributes);

        Y_ABORT_UNLESS(
            static_cast<ui32>(NDqs::ENodeIdLimits::MinWorkerNodeId) <= nodeId &&
            nodeId < static_cast<ui32>(NDqs::ENodeIdLimits::MaxWorkerNodeId));

        Cerr << "My nodeId: " << nodeId << Endl;

        if (enablePorto) {
            Cerr << "Configure porto" << Endl;
            NDq::ConfigureTaskRunnerPorto(backendConfig, pfOptions);
            Cerr << "Configure porto done" << Endl;
        }

        auto dqSensors = GetSensorsGroupFor(NSensorComponent::kDq);
        pfOptions.Counters = dqSensors->GetSubgroup("component", "task_runner_pipe");
        THolder<NActors::TActorSystemSetup> setup;
        TIntrusivePtr<NActors::NLog::TSettings> logSettings;
        std::tie(setup, logSettings) = BuildActorSetup(
            nodeId,
            ip,
            listeningPort.Addr.GetPort(),
            listeningPort.Socket->Release(),
            {},
            dqSensors,
            [](const TIntrusivePtr<NActors::TTableNameserverSetup>& setup) {
                return NYql::NDqs::CreateDynamicNameserver(setup);
            },
            Nothing(),
            backendConfig.GetICSettings());

        auto statsCollector = CreateStatsCollector(5, *setup, dqSensors);

        auto actorSystem = MakeHolder<NActors::TActorSystem>(setup, nullptr, logSettings);

        actorSystem->Start();

        actorSystem->Register(statsCollector);

        TVector<TString> hostPortPairs;
        for (auto hostPortPair : coordinatorConfig.GetServiceNodeHostPort()) {
            hostPortPairs.emplace_back(hostPortPair);
            // tests
            if (hostPortPair.StartsWith("localhost")) {
                rmOptions.ExitOnPingFail = true;
            }
        }

        WorkerConfigurator->ConfigureMetrics(loggerConfig, actorSystem, backendConfig, rmOptions, nodeId);

        // rmOptions.MetricsRegistry = CreateMetricsRegistry(dqSensors); // send metrics to gwm, unsupported
        auto resolver = coordinator->CreateServiceNodeResolver(actorSystem.Get(), hostPortPairs);
        actorSystem->Register(coordinator->CreateServiceNodePinger(resolver, rmOptions, attributes));

        NLog::YqlLogger().UpdateProcInfo(jobId + "/" + GetGuidAsString(coordinator->GetRuntimeData()->WorkerId));

        // For testing only
        THashMap<TString, TString> clusterMapping;
        clusterMapping["plato"] = backendConfig.GetClusterName();

        auto proxyFactory = NTaskRunnerProxy::CreatePipeFactory(pfOptions);
        auto invokerFactory = CreateConcurrentInvokerFactory(2 * capacity);
        auto taskRunnerActorFactory = NTaskRunnerActor::CreateTaskRunnerActorFactory(proxyFactory, invokerFactory, coordinator->GetRuntimeData());

        TLocalWorkerManagerOptions lwmOptions;
        lwmOptions.Factory = proxyFactory;
        lwmOptions.TaskRunnerActorFactory = taskRunnerActorFactory;
        lwmOptions.AsyncIoFactory = WorkerConfigurator->CreateAsyncIoFactory();
        lwmOptions.RuntimeData = coordinator->GetRuntimeData();
        lwmOptions.TaskRunnerInvokerFactory = invokerFactory;
        lwmOptions.ClusterNamesMapping = clusterMapping;
        lwmOptions.ComputeActorOwnsCounters = true;

        auto resman = NDqs::CreateLocalWorkerManager(lwmOptions);

        auto workerManagerActorId = actorSystem->Register(resman);
        actorSystem->RegisterLocalService(MakeWorkerManagerActorID(nodeId), workerManagerActorId);

        if (backendConfig.HasSpillingSettings()) {
            auto spilling = NDq::CreateDqLocalFileSpillingService(
                NDq::TFileSpillingServiceConfig {
                    .Root = backendConfig.GetSpillingSettings().GetRoot(),
                    .MaxTotalSize = backendConfig.GetSpillingSettings().GetMaxTotalSize(),
                    .MaxFileSize = backendConfig.GetSpillingSettings().GetMaxFileSize(),
                    .MaxFilePartSize = backendConfig.GetSpillingSettings().GetMaxFilePartSize(),
                    .IoThreadPoolWorkersCount = backendConfig.GetSpillingSettings().GetIoThreadPoolWorkersCount(),
                    .IoThreadPoolQueueSize = backendConfig.GetSpillingSettings().GetIoThreadPoolQueueSize(),
                    .CleanupOnShutdown = backendConfig.GetSpillingSettings().GetCleanupOnShutdown()
                },
                MakeIntrusive<NDq::TSpillingCounters>(dqSensors)
            );
            auto spillingActor = actorSystem->Register(spilling);
            actorSystem->RegisterLocalService(NDq::MakeDqLocalFileSpillingServiceID(nodeId), spillingActor);
        }

        auto endFuture = ShouldContinue.GetFuture();

        signal(SIGINT, &OnTerminate);
        signal(SIGTERM, &OnTerminate);
        signal(SIGPIPE, SIG_IGN);

        // run forever

        endFuture.Wait();
        WorkerConfigurator->OnWorkerFinish();
        actorSystem->Stop();
        dqSensors->OutputHtml(Cerr);
    }

    REGISTER_VANILLA_JOB(TWorkerJob);

} // namespace NYql::NDq::NWorker
