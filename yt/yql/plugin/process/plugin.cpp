#include "private.h"

#include "config.h"

#include "plugin.h"
#include "process.h"

#include <yt/yql/plugin/config.h>
#include <yt/yql/plugin/native/plugin.h>

#include <yt/yt/ytlib/api/native/config.h>
#include <yt/yt/ytlib/yql_plugin/yql_plugin_proxy.h>

#include <yt/yt/library/process/process.h>

#include <yt/cpp/mapreduce/common/helpers.h>

#include <yt/yt/core/bus/tcp/client.h>
#include <yt/yt/core/bus/tcp/config.h>
#include <yt/yt/core/concurrency/action_queue.h>
#include <yt/yt/core/concurrency/thread_pool.h>
#include <yt/yt/core/logging/config.h>
#include <yt/yt/core/logging/log_manager.h>
#include <yt/yt/core/misc/fs.h>
#include <yt/yt/core/rpc/bus/channel.h>
#include <yt/yt/core/rpc/client.h>
#include <yt/yt/core/ytree/convert.h>

#include <library/cpp/digest/md5/md5.h>
#include <library/cpp/threading/blocking_queue/blocking_queue.h>
#include <library/cpp/yson/node/node_io.h>
#include <library/cpp/yson/parser.h>
#include <library/cpp/yson/writer.h>
#include <library/cpp/yt/logging/backends/arcadia/backend.h>

#include <util/generic/yexception.h>

namespace NYT::NYqlPlugin::NProcess {

using namespace NApi::NNative;
using namespace NConcurrency;
using namespace NProfiling;
using namespace NThreading;
using namespace NYson;
using namespace NYTree;

using NYqlClient::NProto::TYqlQueryFile_EContentType;
using NYqlClient::NProto::TYqlResponse;


static constexpr auto& Logger = ProcessYqlPluginLogger;
constexpr int MODE0711 = S_IRWXU | S_IXGRP | S_IXOTH;

////////////////////////////////////////////////////////////////////////////////

/**
 * Implementation of IYqlPlugin that managees a pool of subprocesses for query
 * execution. Each subprocess handles exactly one query and it is killed after
 * query finishes its execution.
*/
class TProcessYqlPlugin
    : public IYqlPlugin
{
public:
    TProcessYqlPlugin(
        TYqlPluginConfigPtr config,
        TSingletonsConfigPtr singletonsConfig,
        TYqlPluginDynamicConfigPtr initialDynamicConfig,
        TConnectionCompoundConfigPtr clusterConnectionConfig,
        const NProfiling::TProfiler& profiler,
        bool useTokenResolver,
        std::string tokenServiceSocketPath)
        : Config_(std::move(config))
        , DynamicConfig_(std::move(initialDynamicConfig))
        , ConfigTemplate_(BuildPluginConfigTemplate(
            Config_,
            singletonsConfig,
            clusterConnectionConfig,
            useTokenResolver,
            std::move(tokenServiceSocketPath)))
        , DynamicConfigVersion_(0)
        , Queue_(New<TActionQueue>("YqlProcessPlugin"))
        , Invoker_(Queue_->GetInvoker())
        , StartProcessesThreadPool_(CreateThreadPool(64, "YqlProcessPluginStart"))
        , StartProcessInvoker_(StartProcessesThreadPool_->GetInvoker())
        , StandbyProcessesQueue_(Config_->ProcessPluginConfig->SlotCount)
        , StandbyProcessesGauge_(profiler.WithPrefix("/process_yql_plugin").Gauge("/standby_processes"))
        , ActiveProcessesGauge_(profiler.WithPrefix("/process_yql_plugin").Gauge("/active_processes"))
        , ProcessesLimitGauge_(profiler.WithPrefix("/process_yql_plugin").Gauge("/processes_limit"))
    {
        if (Config_->EnableDQ) {
            InitializeDqControllerYqlPlugin(singletonsConfig, profiler);
        }
        ProcessesLimitGauge_.Update(Config_->ProcessPluginConfig->SlotCount);
        InitializeProcessPool();
    }

    void Start() override
    {
        if (DqControllerYqlPlugin_) {
            DqControllerYqlPlugin_->Start();
        }
    }

    TClustersResult GetUsedClusters(
        TQueryId queryId,
        TUserContext userContext,
        TString queryText,
        TYsonString settings,
        std::vector<TQueryFile> files) override
    {
        auto pluginProcessOrError = GetYqlPluginByQueryId(queryId);

        if (!pluginProcessOrError.IsOK()) {
            return TClustersResult{
                .YsonError = ConvertToYsonString<TError>(pluginProcessOrError).ToString()
            };
        }

        auto pluginProcess = pluginProcessOrError.Value();

        return pluginProcess->GetUsedClusters(queryId, std::move(userContext), queryText, settings, files);
    }

    TClustersResult GetClustersInfo(TQueryId queryId) override
    {
        auto pluginProcessOrError = GetYqlPluginByQueryId(queryId);
        if (!pluginProcessOrError.IsOK()) {
            return TClustersResult{
                .YsonError = ConvertToYsonString<TError>(pluginProcessOrError).ToString(),
            };
        }
        return pluginProcessOrError.Value()->GetClustersInfo(queryId);
    }

    // Gets an acquired in RegisterQuery subprocess and routes Run call to it.
    // Marks subprocess as active so it would not reinitialize. Long blocking call
    TQueryResult Run(
        TQueryId queryId,
        TUserContext userContext,
        TString queryIdentityToken,
        TYsonString credentials,
        TString queryText,
        TYsonString settings,
        std::vector<TQueryFile> files,
        int executeMode,
        NYqlClient::EQueryType queryType) override
    {
        auto pluginProcessOrError = GetYqlPluginByQueryId(queryId);

        if (!pluginProcessOrError.IsOK()) {
            return TQueryResult{
                .YsonError = ConvertToYsonString<TError>(pluginProcessOrError).ToString()
            };
        }

        auto pluginProcess = pluginProcessOrError.Value();

        YT_TLOG_INFO("Starting query in subprocess")
            .With("QueryId", queryId)
            .With("SlotIndex", pluginProcess->SlotIndex());

        auto result = pluginProcess->Run(
            queryId,
            std::move(userContext),
            queryIdentityToken,
            credentials,
            queryText,
            settings,
            files,
            executeMode,
            queryType);

        YT_TLOG_INFO("Query finished")
            .With("QueryId", queryId)
            .With("SlotIndex", pluginProcess->SlotIndex());
        return result;
    }

    TQueryResult GetProgress(TQueryId queryId, TProgressOptions /*progressOptions*/) override
    {
        auto pluginProcessOrError = GetYqlPluginByQueryId(queryId);
        if (!pluginProcessOrError.IsOK()) {
            return TQueryResult{
                .YsonError = ConvertToYsonString<TError>(pluginProcessOrError).ToString()
                };
        }

        auto pluginProcess = pluginProcessOrError.Value();
        return pluginProcess->GetProgress(queryId, TProgressOptions{});
    }

    TAbortResult Abort(TQueryId queryId) override
    {
        auto pluginProcessOrError = GetYqlPluginByQueryId(queryId);
        if (!pluginProcessOrError.IsOK()) {
            return TAbortResult{
                .YsonError = ConvertToYsonString<TError>(pluginProcessOrError).ToString()
            };
        }

        auto pluginProcess = pluginProcessOrError.Value();
        return pluginProcess->Abort(queryId);
    }

    TGetDeclaredParametersInfoResult GetDeclaredParametersInfo(
        TQueryId queryId,
        TUserContext userContext,
        TString queryIdentityToken,
        TString queryText,
        TYsonString settings,
        TYsonString credentials) override
    {
        auto pluginProcessOrError = GetYqlPluginByQueryId(queryId);
        if (!pluginProcessOrError.IsOK()) {
            THROW_ERROR pluginProcessOrError;
        }

        auto pluginProcess = pluginProcessOrError.Value();
        TGetDeclaredParametersInfoResult result;
        TError error;

        auto makeCommonError = [&] {
            return TError("Failed to get declared parameters in process plugin")
                .With("query_id", queryId)
                .With("slot_index", pluginProcess->SlotIndex());
        };

        try {
            result = pluginProcess->GetDeclaredParametersInfo(
                queryId,
                std::move(userContext),
                queryIdentityToken,
                queryText,
                settings,
                credentials);
        } catch (const std::exception& ex) {
            error = makeCommonError()
                .With(ex);
        } catch (...) {
            error = makeCommonError()
                .With("message", CurrentExceptionMessage());
        }

        if (!error.IsOK()) {
            YT_TLOG_INFO("GetDeclaredParametersInfo call failed")
                .With(error);
            THROW_ERROR error;
        }

        return result;
    }

    void OnDynamicConfigChanged(TYqlPluginDynamicConfigPtr config) override
    {
        auto guard = WriterGuard(ProcessesLock_);
        YT_TLOG_INFO("Updating dynamic config");

        DynamicConfig_ = config;
        ++DynamicConfigVersion_;

        if (DqControllerYqlPlugin_) {
            DqControllerYqlPlugin_->OnDynamicConfigChanged(config);
        }

        while (!StandbyProcessesQueue_.Empty()) {
            auto process = *StandbyProcessesQueue_.Pop();
            YT_TLOG_DEBUG("Stopping process for dynamic config update")
                .With("SlotIndex", process->SlotIndex());
            process->Stop();
        }

        YT_TLOG_INFO("Dynamic config updated");
    }

    void OnUdfMetaChanged(TUdfMetaPtr /*udfMeta*/) override
    {
        // Not implemented
    }

    IMapNodePtr GetOrchidNode() const override
    {
        auto guard = ReaderGuard(ProcessesLock_);
        return BuildYsonNodeFluently()
            .BeginMap()
                .Item("active_processes").Value(RunningYqlQueries_.size())
                .Item("standby_processes").Value(StandbyProcessesQueue_.Size())
                .Item("total_processes").Value(Config_->ProcessPluginConfig->SlotCount)
            .EndMap()->AsMap();
    }

    // Acquires subprocess for query and routes call to it.
    // Acquired process will also be used in subsequent GetClustersInfo,
    // GetUsedClusters and Run calls.
    // If Run call did not happen in one minute, the process will be reinitialized.
    void RegisterQuery(TQueryId queryId, TYsonString settings) override
    {
        // Yql agent calls this method first when staring query, so we acquire
        // process in this call and then use it in GetClustersInfo(),
        // GetUsedClusters() and Run() as well.
        TYqlExecutorProcessPtr acquiredProcess = AcquireSlotForQuery(queryId);

        if (!acquiredProcess) {
            THROW_ERROR_EXCEPTION("No available slots to acquire");
        }

        YT_TLOG_INFO("Acquired slot for query")
            .With("SlotIndex", acquiredProcess->SlotIndex())
            .With("QueryId", queryId);

        try {
            acquiredProcess->RegisterQuery(queryId, std::move(settings));
        } catch (...) {
            OnQueryFinish(queryId, acquiredProcess);
            throw;
        }
    }

    void UnregisterQuery(TQueryId queryId) override
    {
        auto pluginProcessOrError = GetYqlPluginByQueryId(queryId);
        if (!pluginProcessOrError.IsOK()) {
            THROW_ERROR pluginProcessOrError;
        }

        auto pluginProcess = pluginProcessOrError.Value();
        TError error;

        auto makeQueryCleanupError = [&](TStringBuf message) {
            return TError(std::string(message), TError::DisableFormat)
                .With("query_id", queryId)
                .With("slot_index", pluginProcess->SlotIndex());
        };

        auto makeCommonUnregisterError = [&] {
            return makeQueryCleanupError(
                "Failed to unregister query in process plugin");
        };

        auto makeCommonFinishError = [&] {
            return makeQueryCleanupError(
                "Failed to finish query cleanup in process plugin");
        };

        auto appendError = [&](auto&& extraError) {
            if (error.IsOK()) {
                error = std::move(extraError);
            } else if (!extraError.IsOK()) {
                error.Add(std::move(extraError));
            }
        };

        try {
            pluginProcess->UnregisterQuery(queryId);
        } catch (const std::exception& ex) {
            error = makeCommonUnregisterError()
                .With(ex);
        } catch (...) {
            error = makeCommonUnregisterError()
                .With("message", CurrentExceptionMessage());
        }

        try {
            OnQueryFinish(queryId, pluginProcess);
        } catch (const std::exception& ex) {
            appendError(makeCommonFinishError()
                .With(TError(ex)));
        } catch (...) {
            appendError(makeCommonFinishError()
                .With("message", CurrentExceptionMessage()));
        }

        if (!error.IsOK()) {
            YT_TLOG_INFO("UnregisterQuery call failed")
                .With(error);
            THROW_ERROR error;
        }
    }

private:
    static TString SocketName;

    TYqlPluginConfigPtr Config_;
    TYqlPluginDynamicConfigPtr DynamicConfig_;
    TProcessYqlPluginInternalConfigPtr ConfigTemplate_;

    int DynamicConfigVersion_;

    TActionQueuePtr Queue_;
    IInvokerPtr Invoker_;

    IThreadPoolPtr StartProcessesThreadPool_;
    IInvokerPtr StartProcessInvoker_;

    std::unique_ptr<IYqlPlugin> DqControllerYqlPlugin_;

    YT_DECLARE_SPIN_LOCK(TReaderWriterSpinLock, ProcessesLock_);
    THashMap<TQueryId, TYqlExecutorProcessPtr> RunningYqlQueries_;
    ::NThreading::TBlockingQueue<TYqlExecutorProcessPtr> StandbyProcessesQueue_;

    TGauge StandbyProcessesGauge_;
    TGauge ActiveProcessesGauge_;
    TGauge ProcessesLimitGauge_;

    TYqlExecutorProcessPtr AcquireSlotForQuery(TQueryId queryId) noexcept
    {
        auto acquiredProcess = StandbyProcessesQueue_.Pop();

        if (!acquiredProcess) {
            YT_TLOG_ERROR("Standby processes queue has been shut down; cannot acquire process for query")
                .With("QueryId", queryId);
            return nullptr;
        }

        auto guard = WriterGuard(ProcessesLock_);

        RunningYqlQueries_[queryId] = *acquiredProcess;

        StandbyProcessesGauge_.Update(StandbyProcessesQueue_.Size());
        ActiveProcessesGauge_.Update(RunningYqlQueries_.size());

        // We should check whether query was started in process. If it did not, then
        // we need to restart process, because otherwise it will be stuck forever.
        NConcurrency::TDelayedExecutor::Submit(
            BIND(&TProcessYqlPlugin::CheckProcessIsActive, this, *acquiredProcess, queryId),
            Config_->ProcessPluginConfig->CheckProcessActiveDelay,
            Invoker_);

        return *acquiredProcess;
    }

    TErrorOr<TYqlExecutorProcessPtr> GetYqlPluginByQueryId(TQueryId queryId)
    {
        auto guard = ReaderGuard(ProcessesLock_);

        if (!RunningYqlQueries_.contains(queryId)) {
            YT_TLOG_WARNING("Query was not found in running queries")
                .With("QueryId", queryId);
            return TError("Query %v was not found in running queries", queryId);
        }

        return RunningYqlQueries_[queryId];
    }

    void CleanupAfterQueryFinish(const TYqlExecutorProcessPtr& process)
    {
        auto guard = WriterGuard(ProcessesLock_);
        // A process may exit before Run sets ActiveQueryId, or after the same
        // query id has been retried in another process. Match the process itself.
        for (const auto& [queryId, queryProcess] : RunningYqlQueries_) {
            if (queryProcess == process) {
                RunningYqlQueries_.erase(queryId);
                break;
            }
        }
        ActiveProcessesGauge_.Update(RunningYqlQueries_.size());
        StandbyProcessesGauge_.Update(StandbyProcessesQueue_.Size());
    }

    void CheckProcessIsActive(TYqlExecutorProcessPtr process, TGuid queryId)
    {
        if (process->ActiveQueryId()) {
            return;
        }
        YT_TLOG_WARNING("Query did not start after acquiring process; restarting process")
            .With("SlotIndex", process->SlotIndex())
            .With("QueryId", queryId);
        process->Stop();
        CleanupAfterQueryFinish(process);
    }

    void StartPluginInProcess(TYqlExecutorProcessPtr process)
    {
        int slotIndex = process->SlotIndex();
        YT_TLOG_DEBUG("Starting plugin in process")
            .With("SlotIndex", slotIndex);

        bool success = process->WaitReady();

        auto restartProcess = [this, process, slotIndex]() {
            process->Stop();
            YT_UNUSED_FUTURE(StartPluginProcess(slotIndex));
        };

        if (!success) {
            YT_TLOG_ERROR("All attempts to start plugin in process failed, restarting process")
                .With("SlotIndex", slotIndex);
            restartProcess();
            return;
        }

        auto guard = WriterGuard(ProcessesLock_);
        if (process->DynamicConfigVersion() < DynamicConfigVersion_) {
            YT_TLOG_DEBUG("Dynamic config was updated during process start; restarting process")
                .With("SlotIndex", slotIndex);
            restartProcess();
            return;
        }

        StandbyProcessesQueue_.Push(process);
        StandbyProcessesGauge_.Update(StandbyProcessesQueue_.Size());

        process->SubscribeOnFinish(
            BIND([slotIndex, process, this](const TErrorOr<void> result) {
                YT_TLOG_DEBUG("Process finished")
                    .With("SlotIndex", slotIndex)
                    .With(result);
                CleanupAfterQueryFinish(process);
                YT_UNUSED_FUTURE(StartPluginProcess(slotIndex));
            }).Via(Invoker_));

        YT_TLOG_INFO("Successfully started plugin in subprocess")
            .With("SlotIndex", slotIndex);
    }

    void OnQueryFinish(TQueryId queryId, TYqlExecutorProcessPtr process)
    {
        YT_TLOG_DEBUG("Query finished, cleaning up and restarting process")
            .With("QueryId", queryId)
            .With("SlotIndex", process->SlotIndex());

        CleanupAfterQueryFinish(process);
        process->Stop();
    }

    void InitializeProcessPool()
    {
        try {
            YT_TLOG_INFO("Initializing process pool");
            std::vector<TFuture<void>> futures;
            for (int i = 0; i < Config_->ProcessPluginConfig->SlotCount; ++i) {
                futures.emplace_back(StartPluginProcess(i));
            }

            WaitFor(AllSucceeded(futures)).ThrowOnError();
            YT_TLOG_INFO("Process pool initialized");
        } catch (const std::exception& ex) {
            YT_TLOG_ERROR("Failed to initialize")
                .With(ex);
        }
    }

    TFuture<void> StartPluginProcess(int slotIndex)
    {
        YT_TLOG_INFO("Starting yql plugin process")
            .With("SlotIndex", slotIndex);

        return BIND_NO_PROPAGATE(&TProcessYqlPlugin::StartProcess, Passed(this), slotIndex)
            .AsyncVia(StartProcessInvoker_)
            .Run()
            .Apply(BIND_NO_PROPAGATE([this, slotIndex](const TErrorOr<TYqlExecutorProcessPtr>& result) {
                if (!result.IsOK()) {
                    YT_TLOG_WARNING("Failed to start yql plugin process, trying again")
                        .With("SlotIndex", slotIndex)
                        .With(result);
                    YT_UNUSED_FUTURE(StartPluginProcess(slotIndex));
                    return;
                }
                YT_TLOG_DEBUG("Successfully started process, starting yql plugin in process")
                    .With("SlotIndex", slotIndex);
                StartPluginInProcess(result.Value());
            }));
    }

    TString GetSlotPath(int slotIndex) const
    {
        return NFS::CombinePaths({Config_->ProcessPluginConfig->SlotsRootPath, Format("%v", slotIndex)});
    }

    TString GetUnixDomainSocketPath(int slotIndex) const
    {
        return NFS::CombinePaths(GetSlotPath(slotIndex), SocketName);
    }

    TYqlExecutorProcessPtr StartProcess(int slotIndex)
    {
        YT_TLOG_DEBUG("Starting plugin process")
            .With("SlotIndex", slotIndex);
        auto guard = ReaderGuard(ProcessesLock_);
        auto workingDirectory = GetSlotPath(slotIndex);
        NFS::MakeDirRecursive(workingDirectory, MODE0711);
        auto unixDomainSocketPath = GetUnixDomainSocketPath(slotIndex);

        if (NFS::Exists(unixDomainSocketPath)) {
            NFS::Remove(unixDomainSocketPath);
        }

        auto serverConfig = NBus::NTcp::TBusServerConfig::CreateUds(unixDomainSocketPath);
        auto clientConfig = NBus::NTcp::TBusClientConfig::CreateUds(unixDomainSocketPath);

        auto config = BuildProcessConfig(slotIndex, serverConfig);

        auto client = NBus::NTcp::CreateBusClient(clientConfig);

        auto process = New<TSimpleProcess>(YqlAgentProgramName);

        WriteConfig(config, NFS::CombinePaths(workingDirectory, YqlPluginConfigFilename));

        process->SetWorkingDirectory(workingDirectory);
        process->AddArguments({
            YqlPluginSubcommandName,
            "--config", YqlPluginConfigFilename
        });

        auto proxy = TYqlPluginProxy(NRpc::NBus::CreateBusChannel(client));
        proxy.SetDefaultTimeout(Config_->ProcessPluginConfig->DefaultRequestTimeout);

        return New<TYqlExecutorProcess>(
            slotIndex,
            DynamicConfigVersion_,
            std::move(proxy),
            unixDomainSocketPath,
            process,
            process->Spawn(),
            Config_->ProcessPluginConfig->RunRequestTimeout);
    }

    TProcessYqlPluginInternalConfigPtr BuildProcessConfig(int slotIndex, NBus::NTcp::TBusServerConfigPtr serverConfig)
    {
        auto config = NYTree::CloneYsonStruct(ConfigTemplate_);

        config->SlotIndex = slotIndex;
        config->BusServer = serverConfig;

        auto logManagerConfig = config->SingletonsConfig->GetSingletonConfig<NLogging::TLogManagerConfig>();
        logManagerConfig->UpdateWriters([&](const NYTree::IMapNodePtr& writerConfigNode) {
            auto writerConfig = ConvertTo<NLogging::TLogWriterConfigPtr>(writerConfigNode);
            if (writerConfig->Type != NLogging::TFileLogWriterConfig::WriterType) {
                return writerConfigNode;
            }

            auto fileLogWriterConfig = ConvertTo<NLogging::TFileLogWriterConfigPtr>(writerConfigNode);
            TString logsDirectory = NFS::CombinePaths(GetSlotPath(slotIndex), "logs");
            NFS::MakeDirRecursive(logsDirectory, MODE0711);
            fileLogWriterConfig->FileName = NFS::CombinePaths(logsDirectory, NFS::GetFileName(fileLogWriterConfig->FileName));

            return ConvertTo<NYTree::IMapNodePtr>(fileLogWriterConfig);
        });

        config->SetSingletonConfig(config->SingletonsConfig->GetSingletonConfig<NLogging::TLogManagerConfig>());

        config->PluginDynamicConfig = DynamicConfig_;

        return config;
    }

    void WriteConfig(TProcessYqlPluginInternalConfigPtr config, TString configPath)
    {
        try {
            TFile file(configPath, CreateAlways | WrOnly | Seq | CloseOnExec);
            TUnbufferedFileOutput output(file);
            TBufferedYsonWriter writer(&output, EYsonFormat::Pretty);
            Serialize(config, &writer);
            writer.Flush();
        } catch (const std::exception& ex) {
            YT_TLOG_ERROR("Failed to write process config")
                .With(ex);
            throw;
        }

        YT_TLOG_DEBUG("Yql plugin config successfully written")
            .With("SlotIndex", config->SlotIndex)
            .With("ConfigPath", configPath);
    }

    static TProcessYqlPluginInternalConfigPtr BuildPluginConfigTemplate(
        TYqlPluginConfigPtr config,
        TSingletonsConfigPtr singletonsConfig,
        TConnectionCompoundConfigPtr clusterConnectionConfig,
        bool useTokenResolver,
        std::string tokenServiceSocketPath)
    {
        auto result = New<TProcessYqlPluginInternalConfig>();

        auto pluginSingletonsConfig = CloneYsonStruct(singletonsConfig);

        pluginSingletonsConfig->SetSingletonConfig(config->ProcessPluginConfig->LogManagerTemplate);

        result->SingletonsConfig = pluginSingletonsConfig;
        result->ClusterConnection = clusterConnectionConfig;

        result->PluginConfig = config;

        result->UseTokenResolver = useTokenResolver;
        result->TokenServiceSocketPath = std::move(tokenServiceSocketPath);
        return result;
    }

    void InitializeDqControllerYqlPlugin(TSingletonsConfigPtr singletonsConfig, const NProfiling::TProfiler& profiler)
    {
        const bool startDqManager = Config_->EnableDQ
            && !Config_->DQManagerConfig->YTBackends.empty();
        auto options = ConvertToNativePluginOptions(
            Config_,
            DynamicConfig_,
            ConvertToYsonString(singletonsConfig),
            NYT::NLogging::CreateArcadiaLogBackend(NLogging::TLogger("YqlPlugin")),
            /*startDqManager*/ startDqManager,
            /*enableClique*/ false,
            ConfigTemplate_->UseTokenResolver,
            ConfigTemplate_->TokenServiceSocketPath);
        options.DqProfiler = profiler.WithPrefix("/dq");
        DqControllerYqlPlugin_ = CreateYqlPlugin(std::move(options));
    }
};

////////////////////////////////////////////////////////////////////////////////

TString TProcessYqlPlugin::SocketName = "yql-plugin.sock";

////////////////////////////////////////////////////////////////////////////////

std::unique_ptr<IYqlPlugin> CreateProcessYqlPlugin(
    TYqlPluginConfigPtr pluginConfig,
    TSingletonsConfigPtr singletonsConfig,
    TYqlPluginDynamicConfigPtr pluginInitialDynamicConfig,
    TConnectionCompoundConfigPtr clusterConnectionConfig,
    const NProfiling::TProfiler& profiler,
    bool useTokenResolver,
    std::string tokenServiceSocketPath)
{
    return std::make_unique<TProcessYqlPlugin>(
        std::move(pluginConfig),
        std::move(singletonsConfig),
        std::move(pluginInitialDynamicConfig),
        std::move(clusterConnectionConfig),
        profiler,
        useTokenResolver,
        std::move(tokenServiceSocketPath));
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NYqlPlugin::NProcess
