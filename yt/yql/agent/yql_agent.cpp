#include "yql_agent.h"

#include "config.h"
#include "interop.h"
#include "token_manager.h"
#include "udf_meta_manager.h"

#include <yt/yql/plugin/plugin.h>
#include <yt/yql/plugin/native/plugin.h>
#include <yt/yql/plugin/process/plugin.h>
#include <yt/yql/plugin/qtworker/plugin.h>

#include <yt/yt/ytlib/api/native/client.h>
#include <yt/yt/ytlib/hive/cluster_directory.h>
#include <yt/yt/ytlib/yql_client/public.h>

#include <yt/yt/client/api/file_reader.h>
#include <yt/yt/client/api/options.h>
#include <yt/yt/client/object_client/public.h>
#include <yt/yt/client/security_client/acl.h>
#include <yt/yt/client/security_client/public.h>

#include <yt/yt/core/ypath/helpers.h>

#include <yt/yt/core/ytree/ephemeral_node_factory.h>
#include <yt/yt/core/ytree/fluent.h>

#include <yt/yt/core/actions/bind.h>
#include <yt/yt/core/actions/cancelable_context.h>
#include <yt/yt/core/actions/future.h>

#include <yt/yt/core/concurrency/coroutine.h>
#include <yt/yt/core/concurrency/scheduler_api.h>
#include <yt/yt/core/concurrency/thread_pool.h>

#include <yt/yt/core/logging/config.h>
#include <yt/yt/core/logging/fluent_log.h>

#include <yt/yt/core/misc/finally.h>

#include <yt/yt/core/net/config.h>

#include <yql/essentials/public/langver/yql_langver.h>

#include <library/cpp/yt/logging/backends/arcadia/backend.h>

#include <util/generic/algorithm.h>
#include <util/generic/hash_set.h>
#include <util/generic/yexception.h>
#include <util/string/builder.h>

#include <string>
#include <vector>

namespace NYT::NYqlAgent {

using namespace NApi::NNative;
using namespace NConcurrency;
using namespace NHiveClient;
using namespace NLogging;
using namespace NSecurityClient;
using namespace NThreading;
using namespace NYqlClient;
using namespace NYqlClient::NProto;
using namespace NYqlPlugin;
using namespace NYqlPlugin::NProcess;
using namespace NYson;
using namespace NYTree;

constinit const auto Logger = YqlAgentLogger;

////////////////////////////////////////////////////////////////////////////////

class TActiveQueriesGuard
{
public:
    TActiveQueriesGuard() = delete;

    TActiveQueriesGuard(
        int maxSimultaneousQueries,
        std::atomic<int>* activeQueries)
        : ActiveQueries_(activeQueries)
    {
        IsTaken_ = true;
        auto queries = ActiveQueries_->load();
        do {
            if (queries >= maxSimultaneousQueries) {
                IsTaken_ = false;
                break;
            }
        } while (!ActiveQueries_->compare_exchange_weak(queries, queries + 1));

    }

    ~TActiveQueriesGuard()
    {
        if (IsTaken_) {
            ActiveQueries_->fetch_add(-1);
        }
    }

    bool IsTaken()
    {
        return IsTaken_;
    }

private:
    std::atomic<int>* const ActiveQueries_;
    bool IsTaken_;
};

class TActiveQueriesGuardFactory
{
public:
    explicit TActiveQueriesGuardFactory(int maxSimultaneousQueries)
        : MaxSimultaneousQueries_(maxSimultaneousQueries)
    { }

    void Update(int maxSimultaneousQueries)
    {
        MaxSimultaneousQueries_ = maxSimultaneousQueries;
    }

    TActiveQueriesGuard CreateGuard()
    {
        return TActiveQueriesGuard(MaxSimultaneousQueries_, &ActiveQueries_);
    }

    int GetGuardedValue() const
    {
        return ActiveQueries_.load();
    }

private:
    int MaxSimultaneousQueries_;
    std::atomic<int> ActiveQueries_;
};

struct TQueryState
{
    TQueryId QueryId;
    bool Registered = false;

    std::optional<TQueryIdentity> QueryIdentity;

    TError Error;
    TError CleanupError;
};

struct TDiscoveredSecret
{
    TYsonString Content;
    std::optional<TYsonString> Category;
    std::optional<TYsonString> Subcategory;
};

////////////////////////////////////////////////////////////////////////////////

namespace {

void LogQueryFinished(
    TQueryId queryId,
    const TString& user,
    const TReqStartQuery& request,
    const TString& agentId,
    const std::optional<TString>& flavor,
    const std::optional<TYsonString>& progress,
    const std::optional<TString>& ast,
    const std::optional<TYsonString>& statistics,
    const std::optional<TYsonString>& plan,
    const TError& agentError,
    const TError& yqlError)
{
    std::optional<TYsonString> settings;
    if (request.yql_request().has_settings()) {
        settings = SanitizeQuerySettingsForLogging(TYsonString(request.yql_request().settings()));
        if (!settings) {
            settings = ConvertToYsonString("Failed to parse query settings for logging");
        }
    }

    LogStructuredEventFluently(YqlAgentStructuredLogger(), ELogLevel::Info)
        .Item("log_timestamp").Value(TInstant::Now())
        .Item("query_id").Value(queryId)
        .Item("query").Value(request.yql_request().query())
        .Item("user").Value(user)
        .Item("agent_id").Value(agentId)
        .Item("execute_mode").Value(request.yql_request().mode())
        .DoIf(settings.has_value(), [&] (auto fluent) {
            fluent.Item("settings").Value(*settings);
        })
        .DoIf(flavor.has_value(), [&] (auto fluent) {
            fluent.Item("flavor").Value(*flavor);
        })
        .DoIf(progress.has_value(), [&] (auto fluent) {
            fluent.Item("progress").Value(*progress);
        })
        .DoIf(ast.has_value(), [&] (auto fluent) {
            fluent.Item("ast").Value(*ast);
        })
        .DoIf(statistics.has_value(), [&] (auto fluent) {
            fluent.Item("statistics").Value(*statistics);
        })
        .DoIf(plan.has_value(), [&] (auto fluent) {
            fluent.Item("plan").Value(*plan);
        })
        .DoIf(!agentError.IsOK(), [&] (auto fluent) {
            fluent.Item("agent_error").Value(agentError);
        })
        .DoIf(!yqlError.IsOK(), [&] (auto fluent) {
            fluent.Item("yql_error").Value(yqlError);
        })
        .Finish();
}

std::optional<NYql::TLangVersion> ParseYQLVersion(const std::string& version)
{
    NYql::TLangVersion result;
    if (NYql::ParseLangVersion(version, result) && NYql::IsValidLangVersion(result)) {
        return result;
    }
    return {};
}

} // namespace

////////////////////////////////////////////////////////////////////////////////

class TYqlAgent
    : public IYqlAgent
{
public:
    TYqlAgent(
        TBootstrap* bootstrap,
        TYqlAgentServerConfigPtr serverConfig,
        TYqlAgentConfigPtr yqlAgentConfig,
        TYqlAgentDynamicConfigPtr dynamicConfig,
        TClusterDirectoryPtr clusterDirectory,
        TClientDirectoryPtr clientDirectory,
        IInvokerPtr controlInvoker,
        ITokenManagerPtr tokenManager,
        TString agentId)
        : SupportedFlavors_(serverConfig->SupportedFlavors)
        , ProtoDynamicConfigsPath_(serverConfig->ProtoDynamicConfigsPath)
        , SingletonsConfig_(std::move(serverConfig))
        , Config_(std::move(yqlAgentConfig))
        , ClusterDirectory_(std::move(clusterDirectory))
        , ClientDirectory_(std::move(clientDirectory))
        , ControlInvoker_(std::move(controlInvoker))
        , TokenManager_(std::move(tokenManager))
        , AgentId_(std::move(agentId))
        , Client_(bootstrap->GetClient())
        , DynamicConfig_(std::move(dynamicConfig))
        , ProtoConfigsUpdater_(New<TPeriodicExecutor>(
            ControlInvoker_,
            BIND(&TYqlAgent::UpdateProtoDynamicConfigs, MakeWeak(this)),
            DynamicConfig_->ProtoConfigsUpdatePeriod))
        , UdfMetaManager_(New<TUdfMetaManager>(Config_->UdfMetaPath, Client_, ControlInvoker_))
        , ThreadPool_(CreateThreadPool(Config_->YqlThreadCount, "Yql"))
    {
        UdfMetaManager_->SubscribeBeforeConfigChanged(
            BIND(&TYqlAgent::OnUdfMetaChanged, MakeWeak(this)));

        static const TYsonString EmptyMap = TYsonString(TString("{}"));

        auto clustersConfig = Config_->GatewayConfig->AsMap()->GetChildOrThrow("cluster_mapping")->AsList();

        NYTree::IListNodePtr ytflowClustersConfig;
        if (auto clusterMapping = Config_->YtflowGatewayConfig->AsMap()->FindChild("cluster_mapping")) {
            ytflowClustersConfig = clusterMapping->AsList();
        } else {
            ytflowClustersConfig = GetEphemeralNodeFactory()->CreateList();
            Config_->YtflowGatewayConfig->AsMap()->AddChild("cluster_mapping", ytflowClustersConfig);
        }

        auto singletonsConfigDefaultLogging = CloneYsonStruct(SingletonsConfig_);
        // Compressed logs are broken if plugin tries to open and write to them.
        singletonsConfigDefaultLogging->SetSingletonConfig(TLogManagerConfig::CreateDefault());

        auto singletonsConfigString = singletonsConfigDefaultLogging
            ? ConvertToYsonString(singletonsConfigDefaultLogging)
            : EmptyMap;

        if (!Config_->DQManagerConfig->AddressResolver) {
            Config_->DQManagerConfig->AddressResolver = SingletonsConfig_->GetSingletonConfig<NNet::TAddressResolverConfig>();
        }

        THashSet<TString> presentClusters;
        for (const auto& cluster : clustersConfig->GetChildren()) {
            presentClusters.insert(cluster->AsMap()->GetChildOrThrow("name")->GetValue<TString>());
        }

        THashSet<TString> ytflowPresentClusters;
        for (const auto& cluster : ytflowClustersConfig->GetChildren()) {
            ytflowPresentClusters.insert(cluster->AsMap()->GetChildOrThrow("name")->GetValue<TString>());
        }

        for (const auto& clusterName : ClusterDirectory_->GetClusterNames()) {
            if (!presentClusters.contains(clusterName)) {
                auto cluster = NYTree::BuildYsonNodeFluently()
                    .BeginMap()
                        .Item("name").Value(clusterName)
                        .Item("cluster").Value(clusterName)
                    .EndMap();
                auto settings = TYqlPluginConfig::MergeClusterDefaultSettings(GetEphemeralNodeFactory()->CreateList());
                cluster->AsMap()->AddChild("settings", std::move(settings));
                clustersConfig->AddChild(std::move(cluster));
            }

            if (!ytflowPresentClusters.contains(clusterName)) {
                auto cluster = NYTree::BuildYsonNodeFluently()
                    .BeginMap()
                        .Item("name").Value(clusterName)
                        .Item("real_name").Value(clusterName)
                        .Item("proxy_url").Value(clusterName)
                    .EndMap();
                auto settings = TYqlPluginConfig::MergeClusterDefaultSettings(GetEphemeralNodeFactory()->CreateList());
                cluster->AsMap()->AddChild("settings", std::move(settings));
                ytflowClustersConfig->AddChild(std::move(cluster));
            }
        }

        InitYqlVersions();

        TYqlPluginDynamicConfigPtr pluginInitialDynamicConfig = New<TYqlPluginDynamicConfig>();
        pluginInitialDynamicConfig->GatewaysConfig = DynamicConfig_->GatewaysConfig
            ? ConvertToYsonString(DynamicConfig_->GatewaysConfig)
            : TYsonString();
        pluginInitialDynamicConfig->MaxSupportedYqlVersion = MaxSupportedYqlVersionStr_;
        pluginInitialDynamicConfig->ProtoGatewaysConfigs = ReadProtoDynamicGatewaysConfigs();

        auto tokenServiceSocketPath = Config_->UseTokenResolver
            ? Config_->TokenService->UnixSocketPath
            : std::string();

        auto options = ConvertToNativePluginOptions(
            Config_,
            pluginInitialDynamicConfig,
            singletonsConfigString,
            CreateArcadiaLogBackend(TLogger("YqlPlugin")),
            /*startDqManager*/ Config_->EnableDQ && !Config_->UseQtWorkerYqlPlugin,
            /*enableClique*/ Config_->UseQtWorkerYqlPlugin,
            Config_->UseTokenResolver,
            tokenServiceSocketPath);
        options.DqProfiler = YqlAgentProfiler().WithPrefix("/dq");

        if (Config_->UseQtWorkerYqlPlugin) {
            auto qtOptions = ConvertToQtWorkerPluginOptions(
                std::move(options),
                CreateArcadiaLogBackend(TLogger("QtWorkerPlugin")),
                Config_->QtWorkerInspectorPort,
                *Config_->QtWorkerGatewaysConfigPath,
                !Config_->UseTokenResolver);
            YqlPlugin_ = CreateQtWorkerYqlPlugin(std::move(qtOptions));
        } else {
            // NB: under debug build this method does not fit in regular fiber stack
            // due to python udf loading
            using TSignature = void(TYqlNativePluginOptions);
            auto coroutine = TCoroutine<TSignature>(
                BIND([
                    self = MakeStrong(this),
                    bootstrap,
                    singletonsConfigDefaultLogging,
                    pluginInitialDynamicConfig,
                    tokenServiceSocketPath
                ] (
                    TCoroutine<TSignature>& /*coroutine*/,
                    TYqlNativePluginOptions options
                ) {
                    self->YqlPlugin_ = self->Config_->ProcessPluginConfig->Enabled
                        ? CreateProcessYqlPlugin(
                            self->Config_,
                            singletonsConfigDefaultLogging,
                            pluginInitialDynamicConfig,
                            bootstrap->GetClusterConnectionConfig(),
                            YqlAgentProfiler(),
                            self->Config_->UseTokenResolver,
                            tokenServiceSocketPath)
                        : CreateYqlPlugin(std::move(options));
                }),
                EExecutionStackKind::Large);

            coroutine.Run(std::move(options));
            YT_VERIFY(coroutine.IsCompleted());
        }

        ActiveQueriesGuardFactory_ = std::make_unique<TActiveQueriesGuardFactory>(
            DynamicConfig_->MaxSimultaneousQueries);

        YqlAgentProfiler().AddFuncGauge("/active_queries", MakeStrong(this), [this] {
            return ActiveQueriesGuardFactory_->GetGuardedValue();
        });
    }

    void Start() override
    {
        UdfMetaManager_->Start();
        YqlPlugin_->Start();
        if (Config_->UseQtWorkerYqlPlugin) {
            ProtoConfigsUpdater_->Start();
        }

    }

    void Stop() override
    { }

    NYTree::IYPathServicePtr CreateOrchidService() const override
    {
        auto producer = BIND_NO_PROPAGATE(&TYqlAgent::BuildOrchid, MakeStrong(this));
        return IYPathService::FromProducer(producer)
            ->Via(ControlInvoker_);
    }

    void UpdateProtoDynamicConfigs()
    {
        if (!Config_->UseQtWorkerYqlPlugin) {
            return;
        }

        auto protoDynamicGatewaysConfigs = ReadProtoDynamicGatewaysConfigs();
        TYqlPluginDynamicConfigPtr pluginDynamicConfig = New<TYqlPluginDynamicConfig>();
        pluginDynamicConfig->ProtoGatewaysConfigs = std::move(protoDynamicGatewaysConfigs);
        YT_TLOG_DEBUG("Updating YQL plugin proto gateways configs")
            .With("ProtoGatewaysConfigs", pluginDynamicConfig->ProtoGatewaysConfigs);
        YqlPlugin_->OnDynamicConfigChanged(std::move(pluginDynamicConfig));
    }

    void OnDynamicConfigChanged(
        const TYqlAgentDynamicConfigPtr& /*oldConfig*/,
        const TYqlAgentDynamicConfigPtr& newConfig) override
    {
        DynamicConfig_ = newConfig;
        if (DynamicConfig_->MaxSimultaneousQueries >= Config_->YqlThreadCount) {
            YT_TLOG_ERROR("Decreased \"max_simultaneous_queries\"; it should be less than \"yql_thread_count\"")
                .With("MaxSimultaneousQueries", DynamicConfig_->MaxSimultaneousQueries)
                .With("YqlThreadCount", Config_->YqlThreadCount);

            DynamicConfig_->MaxSimultaneousQueries = Config_->YqlThreadCount - 1;
        }
        ActiveQueriesGuardFactory_->Update(DynamicConfig_->MaxSimultaneousQueries);

        ProtoConfigsUpdater_->SetPeriod(DynamicConfig_->ProtoConfigsUpdatePeriod);
        InitYqlVersions();

        if (Config_->UseQtWorkerYqlPlugin) {
            YT_TLOG_ERROR("Old GatewaysConfig is deprecated with qtworker plugin and has been ignored");

            TYqlPluginDynamicConfigPtr pluginDynamicConfig = New<TYqlPluginDynamicConfig>();
            pluginDynamicConfig->MaxSupportedYqlVersion = MaxSupportedYqlVersionStr_;
            YqlPlugin_->OnDynamicConfigChanged(std::move(pluginDynamicConfig));
        } else {
            // TODO(mpereskokova): Remove with native plugin
            TYqlPluginDynamicConfigPtr pluginDynamicConfig = New<TYqlPluginDynamicConfig>();
            pluginDynamicConfig->GatewaysConfig = DynamicConfig_->GatewaysConfig
                    ? ConvertToYsonString(DynamicConfig_->GatewaysConfig)
                    : TYsonString();
            pluginDynamicConfig->MaxSupportedYqlVersion = MaxSupportedYqlVersionStr_;
            YT_TLOG_DEBUG("Updating YQL plugin gateways config")
                .With("GatewaysConfig", pluginDynamicConfig->GatewaysConfig.AsStringBuf());
            YqlPlugin_->OnDynamicConfigChanged(std::move(pluginDynamicConfig));
        }
    }

    THashMap<TString, TString> ReadProtoDynamicGatewaysConfigs()
    {
        if (!Config_->UseQtWorkerYqlPlugin) {
            return {};
        }

        THashMap<TString, TString> configs;
        for (const auto& flavor : SupportedFlavors_) {
            auto path = Format("%v/%v.conf", ProtoDynamicConfigsPath_, flavor);

            try {
                auto modificationTimeOrError = WaitFor(Client_->GetNode(path + "/@modification_time"));
                if (modificationTimeOrError.FindMatching(NYTree::EErrorCode::ResolveError)) {
                    YT_TLOG_DEBUG("Proto dynamic gateways config file does not exist")
                        .With("Flavor", flavor)
                        .With("Path", path);
                    continue;
                }
                auto modificationTime = ConvertTo<TString>(modificationTimeOrError.ValueOrThrow());
                if (ProtoConfigsModificationTime_.contains(flavor) && ProtoConfigsModificationTime_[flavor] == modificationTime) {
                    continue;
                }

                auto fileReader = WaitFor(Client_->CreateFileReader(path)).ValueOrThrow();
                configs[flavor] = TString(fileReader->ReadAll().ToStringBuf());

                ProtoConfigsModificationTime_[flavor] = modificationTime;
            } catch (const std::exception& ex) {
                YT_TLOG_ERROR("Failed to read proto dynamic gateways config")
                    .With("Flavor", flavor)
                    .With("Path", path)
                    .With(ex);
            }
        }

        return configs;
    }

    void OnUdfMetaChanged(
        const TUdfMetaPtr& /*oldMeta*/,
        const TUdfMetaPtr& newMeta)
    {
        YqlPlugin_->OnUdfMetaChanged(newMeta);
    }

    TFuture<std::pair<TRspStartQuery, std::vector<TSharedRef>>> StartQuery(TQueryId queryId, const TString& user, const TReqStartQuery& request) override
    {
        YT_TLOG_INFO("Starting query")
            .With("QueryId", queryId)
            .With("User", user);

        return BIND(&TYqlAgent::DoStartQuery, MakeStrong(this), queryId, user, request)
            .AsyncVia(ThreadPool_->GetInvoker())
            .Run();
    }

    TFuture<void> AbortQuery(TQueryId queryId) override
    {
        return BIND(&TYqlAgent::DoAbortQuery, MakeStrong(this), queryId)
            .AsyncVia(ThreadPool_->GetInvoker())
            .Run();
    }

    TFuture<TRspGetDeclaredParametersInfo> GetDeclaredParametersInfo(const TString& user, const TString& query, const TYsonString& settings) override
    {
        YT_TLOG_INFO("Getting query declared parameters types");

        return BIND(&TYqlAgent::DoGetDeclaredParametersInfo, MakeStrong(this), user, query, settings)
            .AsyncVia(ThreadPool_->GetInvoker())
            .Run();
    }

    TRspGetQueryProgress GetQueryProgress(TQueryId queryId, TProgressOptions progressOptions) override
    {
        YT_TLOG_DEBUG("Getting query progress from YQL plugin")
            .With("QueryId", queryId)
            .With("ProgressOptions.MainRevision", progressOptions.MainRevision)
            .With("ProgressOptions.ProgressRevision", progressOptions.ProgressRevision);

        TRspGetQueryProgress response;

        try {
            auto result = YqlPlugin_->GetProgress(queryId, progressOptions);
            if (result.YsonError) {
                auto error = ConvertTo<TError>(TYsonString(*result.YsonError));
                THROW_ERROR error;
            }
            YT_TLOG_DEBUG("Successfully got query progress from YQL plugin");

            if (result.Plan || result.Statistics || result.Progress || result.ProgressTruncated || result.Ast || result.MainRevision || result.ProgressRevision) {
                TYqlResponse yqlResponse;
                ValidateAndFillYqlResponseField(yqlResponse, result.Plan, &TYqlResponse::mutable_plan);
                ValidateAndFillYqlResponseField(yqlResponse, result.Statistics, &TYqlResponse::mutable_statistics);
                ValidateAndFillYqlResponseField(yqlResponse, result.Progress, &TYqlResponse::mutable_progress);
                if (result.ProgressTruncated) {
                    yqlResponse.set_progress_truncated(*result.ProgressTruncated);
                }
                ValidateAndFillYqlResponseField(yqlResponse, result.Ast, &TYqlResponse::mutable_ast);
                if (result.MainRevision) {
                    yqlResponse.set_main_revision(*result.MainRevision);
                }
                if (result.ProgressRevision) {
                    yqlResponse.set_progress_revision(*result.ProgressRevision);
                }
                response.mutable_yql_response()->Swap(&yqlResponse);
            }
            return response;
        } catch (const std::exception& ex) {
            static constexpr auto Message = "Failed to get query progress"_sb;
            YT_TLOG_INFO(Message)
                .With("QueryId", queryId)
                .With(ex);
            THROW_ERROR_EXCEPTION(Message)
                .With("query_id", queryId)
                .With(ex);
        }
    }

    TRspGetYqlAgentInfo GetYqlAgentInfo() override
    {
        YT_TLOG_DEBUG("Getting YQL agent info");

        TRspGetYqlAgentInfo response;

        std::vector<std::pair<ui32, ui32>> versions {
            #include "yql/essentials/public/langver/yql_langver_list.inc"
        };

        NYql::TLangVersion maxVersion;
        {
            auto guard = ReaderGuard(YqlVersionLock_);
            response.set_default_ui_yql_version(DefaultYqlUILangVersionStr_);
            maxVersion = MaxSupportedYqlVersion_;
        }

        NYql::TLangVersionBuffer buffer;
        for (const auto& [year, minor] : versions) {
            const auto version = NYql::MakeLangVersion(year, minor);
            if (version <= maxVersion) {
                TStringBuf formattedVersion;
                YT_VERIFY(NYql::FormatLangVersion(version, buffer, formattedVersion));
                response.add_available_yql_versions(formattedVersion);
            }
        }

        auto supportedFeatures = BuildYsonStringFluently()
            .BeginMap()
                .Item("declare_params").Value(true)
                .Item("yql_runner").Value(true)
                .Item("progress_v2").Value(Config_->UseQtWorkerYqlPlugin)
            .EndMap();
        response.set_supported_features(supportedFeatures.ToString());


        return response;
    }

    bool IsReady() const override
    {
        return YqlPlugin_->IsReady();
    }

private:
    const std::set<TString> SupportedFlavors_;
    const TString ProtoDynamicConfigsPath_;
    const TSingletonsConfigPtr SingletonsConfig_;
    const TYqlAgentConfigPtr Config_;
    const TClusterDirectoryPtr ClusterDirectory_;
    const TClientDirectoryPtr ClientDirectory_;
    const IInvokerPtr ControlInvoker_;
    const ITokenManagerPtr TokenManager_;
    const TString AgentId_;
    const NApi::NNative::IClientPtr Client_;

    TYqlAgentDynamicConfigPtr DynamicConfig_;

    const TPeriodicExecutorPtr ProtoConfigsUpdater_;

    THashMap<TString, TString> ProtoConfigsModificationTime_;

    YT_DECLARE_SPIN_LOCK(TReaderWriterSpinLock, YqlVersionLock_);
    NYql::TLangVersion MaxSupportedYqlVersion_;
    std::string MaxSupportedYqlVersionStr_;
    std::string DefaultYqlUILangVersionStr_;

    const TUdfMetaManagerPtr UdfMetaManager_;

    std::unique_ptr<IYqlPlugin> YqlPlugin_;

    IThreadPoolPtr ThreadPool_;
    std::unique_ptr<TActiveQueriesGuardFactory> ActiveQueriesGuardFactory_;

    void Cleanup(TQueryState& queryState, TStringBuf cleanupTrigger)
    {
        TCurrentCancelableContextGuard uncancelableGuard(nullptr);

        auto makeCommonCleanupError = [&] {
            return TError("Failed to unregister query during cleanup")
                .With("query_id", queryState.QueryId);
        };

        if (queryState.Registered) {
            try {
                YqlPlugin_->UnregisterQuery(queryState.QueryId);
                queryState.Registered = false;
            } catch (const std::exception& ex) {
                queryState.CleanupError = makeCommonCleanupError()
                    .With(TError(ex));
            } catch (...) {
                queryState.CleanupError = makeCommonCleanupError()
                    .With("message", CurrentExceptionMessage());
            }
        }

        if (queryState.QueryIdentity) {
            TokenManager_->UnregisterQuery(queryState.QueryIdentity->ExecutionId);
        }

        if (!queryState.CleanupError.IsOK()) {
            YT_TLOG_DEBUG("Failed to cleanup query state")
                .With("QueryId", queryState.QueryId)
                .With("CleanupTrigger", cleanupTrigger)
                .With(queryState.CleanupError);
        }
    }

    std::pair<TRspStartQuery, std::vector<TSharedRef>> DoStartQuery(TQueryId queryId, const TString& user, const TReqStartQuery& request)
    {
        auto guard = ActiveQueriesGuardFactory_->CreateGuard();

        if (!guard.IsTaken()) {
            YT_TLOG_INFO("Query was throttled")
                .With("QueryId", queryId)
                .With("User", user);
            THROW_ERROR_EXCEPTION(NYqlClient::EErrorCode::RequestThrottled, "Query was throttled");
        }

        static const auto EmptyMap = TYsonString(TString("{}"));

        const auto& Logger = YqlAgentLogger().WithTag("QueryId", queryId);

        const auto& yqlRequest = request.yql_request();

        TRspStartQuery response;

        auto queryType = FromProto<EQueryType>(yqlRequest.query_type());
        YT_TLOG_INFO("Running query via YQL plugin")
            .With("QueryType", queryType);

        std::vector<TSharedRef> attachments;

        auto queryState = TQueryState{
            .QueryId = queryId,
        };
        TError yqlError;
        std::optional<TString> flavor;
        std::optional<TYsonString> progress;
        std::optional<TString> ast;
        std::optional<TYsonString> statistics;
        std::optional<TYsonString> plan;

        auto makeCommonQueryError = [&] {
            return TError("Failed to run query")
                .With("query_id", queryId);
        };

        auto logQueryFinishedGuard = Finally([&] {
            LogQueryFinished(
                queryId,
                user,
                request,
                AgentId_,
                flavor,
                progress,
                ast,
                statistics,
                plan,
                queryState.Error,
                yqlError);
        });

        try {
            auto userContext = FetchUserContext(user);
            auto query = TString(yqlRequest.query());
            auto settings = yqlRequest.has_settings() ? TYsonString(yqlRequest.settings()) : EmptyMap;
            flavor = DetectFlavorFromSettings(settings);

            std::vector<TQueryFile> files;
            files.reserve(yqlRequest.files_size());
            for (const auto& file : yqlRequest.files()) {
                files.push_back(TQueryFile{
                    .Name = file.name(),
                    .Content = file.content(),
                    .Type = static_cast<EQueryFileContentType>(file.type()),
                });
            }

            TString effectiveTokenUser;
            EYqlTokenPurpose purpose;
            std::optional<TString> allowedCluster;
            switch (queryType) {
            case EQueryType::Regular: {
                effectiveTokenUser = user;
                purpose = EYqlTokenPurpose::Regular;
                break;
            }

            case EQueryType::UdfMeta: {
                if (Config_->UdfMetaUser.empty()) {
                    THROW_ERROR_EXCEPTION(
                        "UDF meta user must be configured to run %Qlv queries",
                        EQueryType::UdfMeta);
                }
                effectiveTokenUser = Config_->UdfMetaUser;
                purpose = EYqlTokenPurpose::UdfMeta;

                const auto& nativeCluster = Client_->GetNativeConnection()->GetClusterName();
                YT_VERIFY(nativeCluster);
                allowedCluster = TString(*nativeCluster);
                break;
            }

            default:
                YT_ABORT();
            }

            queryState.QueryIdentity = TokenManager_->RegisterQuery(
                queryId,
                std::move(effectiveTokenUser),
                purpose,
                allowedCluster);

            YqlPlugin_->RegisterQuery(queryId, settings);
            queryState.Registered = true;

            auto clustersInfo = YqlPlugin_->GetClustersInfo(queryId);
            if (clustersInfo.YsonError) {
                auto error = ConvertTo<TError>(TYsonString(*clustersInfo.YsonError));
                THROW_ERROR error;
            }

            EraseNonYtClusters(clustersInfo.Clusters);

            // TODO(ngc224): revise after proper auth support in UI
            THashMap<TString, THashMap<TString, TString>> credentials;
            TString token;
            if (flavor == DefaultFlavor) {
                switch (queryType) {
                case EQueryType::Regular: {
                    if (!Config_->UseTokenResolver) {
                        auto clustersResult = YqlPlugin_->GetUsedClusters(queryState.QueryId, userContext, query, settings, files);
                        if (clustersResult.YsonError) {
                            auto error = ConvertTo<TError>(TYsonString(*clustersResult.YsonError));
                            THROW_ERROR error;
                        }

                        EraseNonYtClusters(clustersResult.Clusters);

                        std::vector<TString> clusters;
                        clusters.reserve(clustersResult.Clusters.size());
                        for (const auto& [cluster, _] : clustersResult.Clusters) {
                            clusters.push_back(cluster);
                        }

                        token = TokenManager_->IssueTokenForClusters(
                            queryState.QueryIdentity->ExecutionId,
                            clusters);

                        credentials = {
                            {"default_yt", {{"category", "yt"}, {"content", token}}},
                            {"default_ytflow", {{"category", "ytflow"}, {"content", token}}}
                        };
                    }

                    if (!yqlRequest.secrets().empty()) {
                        if (!clustersInfo.DefaultCluster) {
                            THROW_ERROR_EXCEPTION("Default YT cluster is not configured");
                        }
                        FillCredentials(
                            credentials,
                            yqlRequest.secrets(),
                            *clustersInfo.DefaultCluster,
                            user);
                    }
                    break;
                }

                case EQueryType::UdfMeta: {
                    // NB: effectiveTokenUser is UdfMetaUser for udf meta query,
                    // only allowed cluster is YQL agent native cluster
                    token = WaitFor(TokenManager_->GetOrIssueToken(
                        queryState.QueryIdentity->ExecutionId,
                        *allowedCluster))
                        .ValueOrThrow();

                    credentials = {
                        {"default_yt", {{"category", "yt"}, {"content", token}}},
                    };
                    break;
                }
                }
            }

            // This is a long blocking call.
            const auto result = YqlPlugin_->Run(
                queryId,
                std::move(userContext),
                queryState.QueryIdentity->Token,
                ConvertToYsonString(credentials),
                query,
                settings,
                files,
                yqlRequest.mode(),
                queryType);

            progress = std::optional<TYsonString>(result.Progress);
            ast = result.Ast;
            statistics = std::optional<TYsonString>(result.Statistics);
            plan = std::optional<TYsonString>(result.Plan);

            if (result.YsonError) {
                yqlError = ConvertTo<TError>(TYsonString(*result.YsonError));
                YT_TLOG_INFO("YQL plugin query run failed")
                    .With(yqlError);
            } else {
                YT_TLOG_INFO("YQL plugin query run completed");
            }

            TYqlResponse yqlResponse;
            ValidateAndFillYqlResponseField(yqlResponse, result.Plan, &TYqlResponse::mutable_plan);
            ValidateAndFillYqlResponseField(yqlResponse, result.Statistics, &TYqlResponse::mutable_statistics);
            ValidateAndFillYqlResponseField(yqlResponse, result.Progress, &TYqlResponse::mutable_progress);
            if (result.ProgressTruncated) {
                yqlResponse.set_progress_truncated(*result.ProgressTruncated);
            }
            ValidateAndFillYqlResponseField(yqlResponse, result.TaskInfo, &TYqlResponse::mutable_task_info);
            ValidateAndFillYqlResponseField(yqlResponse, result.Ast, &TYqlResponse::mutable_ast);
            ValidateAndFillYqlResponseField(yqlResponse, result.YsonError, &TYqlResponse::mutable_error);
            if (result.MainRevision) {
                yqlResponse.set_main_revision(*result.MainRevision);
            }
            if (result.ProgressRevision) {
                yqlResponse.set_progress_revision(*result.ProgressRevision);
            }
            if (result.YsonResult && !result.YsonError) {
                std::vector<TWireYqlRowset> rowsets;
                switch (queryType) {
                case EQueryType::Regular:
                    rowsets = BuildRowsets(
                        TokenManager_,
                        clustersInfo.Clusters,
                        user,
                        queryState.QueryIdentity->ExecutionId,
                        *result.YsonResult,
                        request.row_count_limit(),
                        request.build_raw_result());
                    break;

                case EQueryType::UdfMeta:
                    rowsets = {BuildRawYsonResultRowset(*result.YsonResult)};
                    break;
                }

                for (const auto& rowset : rowsets) {
                    response.add_incomplete(rowset.Incomplete);
                    if (rowset.Error.IsOK()) {
                        attachments.push_back(rowset.WireRowset);
                        response.add_rowset_errors();

                        if (!rowset.References || rowset.References->Reference.size() != 3 || rowset.References->Reference[0] != "yt") {
                            response.add_full_result();
                        } else {
                            const auto& cluster = rowset.References->Reference[1];
                            const auto& table = rowset.References->Reference[2];
                            const auto fullResult = NYTree::BuildYsonStringFluently()
                                .BeginMap()
                                    .Item("cluster").Value(cluster)
                                    .Item("table_path").Value(table)
                                .EndMap();
                            ToProto(response.add_full_result(), fullResult.AsStringBuf());
                        }
                    } else {
                        attachments.push_back(TSharedRef());
                        ToProto(response.add_rowset_errors(), rowset.Error);
                        response.add_full_result();
                    }
                }
                if (request.build_raw_result()) {
                    for (const auto& rowset : rowsets) {
                        response.add_raw_result_incomplete(rowset.RawResultIncomplete);
                        attachments.push_back(rowset.RawResult ? rowset.RawResult.ToSharedRef() : TSharedRef());
                    }
                }
            }

            response.mutable_yql_response()->Swap(&yqlResponse);
        } catch (const TFiberCanceledException&) {
            queryState.Error = TError(NYT::EErrorCode::Canceled, "Query was canceled");
            Cleanup(queryState, "fiber cancellation");
            throw;
        } catch (const std::exception& ex) {
            queryState.Error = makeCommonQueryError()
                .With(ex);
        } catch (...) {
            queryState.Error = makeCommonQueryError()
                .With("message", CurrentExceptionMessage());
        }

        Cleanup(
            queryState,
            queryState.Error.IsOK()
                ? "successful run"
                : "exception");

        if (!queryState.Error.IsOK()) {
            YT_TLOG_INFO("YQL plugin call failed")
                .With(queryState.Error);
            THROW_ERROR queryState.Error;
        }

        return {response, attachments};
    }

    TRspGetDeclaredParametersInfo DoGetDeclaredParametersInfo(const TString& user, const TString& query, const TYsonString& settings)
    {
        const auto& Logger = YqlAgentLogger();

        TRspGetDeclaredParametersInfo response;

        YT_TLOG_INFO("Getting declared parameters via YQL plugin");

        auto queryState = TQueryState{
            .QueryId = TQueryId::Create(),
        };

        auto makeCommonQueryError = [&] {
            return TError("Failed to get declared parameters for query")
                .With("query_id", queryState.QueryId);
        };

        try {
            auto userContext = FetchUserContext(user);
            queryState.QueryIdentity = TokenManager_->RegisterQuery(
                queryState.QueryId,
                user,
                EYqlTokenPurpose::DeclaredParameters,
                /*allowedCluster*/ {});

            YqlPlugin_->RegisterQuery(queryState.QueryId, settings);
            queryState.Registered = true;

            // TODO(ngc224): revise after proper auth support in UI
            THashMap<TString, THashMap<TString, TString>> credentials;
            if (!Config_->UseTokenResolver) {
                auto clustersResult = YqlPlugin_->GetUsedClusters(queryState.QueryId, userContext, query, settings, {});
                if (clustersResult.YsonError) {
                    auto error = ConvertTo<TError>(TYsonString(*clustersResult.YsonError));
                    THROW_ERROR error;
                }

                EraseNonYtClusters(clustersResult.Clusters);

                std::vector<TString> clusters;
                clusters.reserve(clustersResult.Clusters.size());
                for (const auto& [cluster, _] : clustersResult.Clusters) {
                    clusters.push_back(cluster);
                }

                auto token = TokenManager_->IssueTokenForClusters(
                    queryState.QueryIdentity->ExecutionId,
                    clusters);

                credentials = {
                    {"default_yt", {{"category", "yt"}, {"content", token}}},
                    {"default_ytflow", {{"category", "ytflow"}, {"content", token}}}
                };
            }

            const auto result = YqlPlugin_->GetDeclaredParametersInfo(
                queryState.QueryId,
                std::move(userContext),
                queryState.QueryIdentity->Token,
                query,
                settings,
                ConvertToYsonString(credentials));

            ToProto(response.mutable_declared_parameters_info(), result.YsonParameters.value_or("{}"));

            YT_TLOG_INFO("Successfully got declared parameters via YQL plugin");
        } catch (const TFiberCanceledException&) {
            Cleanup(queryState, "fiber cancellation");
            throw;
        } catch (const std::exception& ex) {
            queryState.Error = makeCommonQueryError()
                .With(ex);
        } catch (...) {
            queryState.Error = makeCommonQueryError()
                .With("message", CurrentExceptionMessage());
        }

        Cleanup(
            queryState,
            queryState.Error.IsOK()
                ? "successful run"
                : "exception");

        if (!queryState.Error.IsOK()) {
            YT_TLOG_INFO("YQL plugin call failed")
                .With(queryState.Error);
            THROW_ERROR queryState.Error;
        }

        return response;
    }

    void DoAbortQuery(TQueryId queryId)
    {
        YT_TLOG_INFO("Aborting query")
            .With("QueryId", queryId);

        try {
            auto abortResult = YqlPlugin_->Abort(queryId);
            YT_TLOG_DEBUG("YQL plugin query abort finished")
                .With("QueryId", queryId);
            if (auto ysonError = abortResult.YsonError) {
                auto error = ConvertTo<TError>(TYsonString(*ysonError));
                error.ThrowOnError();
            }
        } catch (const std::exception& ex) {
            static constexpr auto Message = "Failed to abort query"_sb;
            YT_TLOG_INFO(Message)
                .With("QueryId", queryId)
                .With(ex);
            THROW_ERROR_EXCEPTION(Message)
                .With("query_id", queryId)
                .With(ex);
        }
    }

    void ValidateAndFillYqlResponseField(TYqlResponse& yqlResponse, const std::optional<TString>& rawField, TString* (TYqlResponse::*mutableProtoFieldAccessor)())
    {
        if (!rawField) {
            return;
        }
        // TODO(max42): original YSON tends to unnecessary pretty.
        *((&yqlResponse)->*mutableProtoFieldAccessor)() = *rawField;
    }

    TUserContext FetchUserContext(const TString& user)
    {
        NApi::TGetNodeOptions options;
        options.Attributes = TAttributeFilter({"member_of_closure", "tags", "user_attributes"});
        auto nodeOrError = WaitFor(Client_->GetNode(
            "//sys/users/" + NYPath::ToYPathLiteral(user),
            options));
        if (nodeOrError.FindMatching(NYTree::EErrorCode::ResolveError)) {
            return TUserContext{.User = user};
        }

        auto node = ConvertTo<INodePtr>(nodeOrError.ValueOrThrow());
        const auto& attributes = node->Attributes();
        return TUserContext{
            .User = user,
            .Groups = attributes.Get<std::vector<TString>>("member_of_closure"),
            .Tags = attributes.Get<std::vector<TString>>("tags"),
            .Attributes = ConvertToAttributes(attributes.GetYson("user_attributes")),
        };
    }

    THashSet<std::string> FetchAllowedReadSubjects(
        const IClientPtr& client,
        const TString& path)
    {
        auto aclAttributePath = Format("%v/@effective_acl", path);

        auto acl = ConvertTo<std::vector<TSerializableAccessControlEntry>>(
            WaitFor(client->GetNode(aclAttributePath)).ValueOrThrow());

        THashSet<std::string> allowedReadSubjects;

        for (const auto& ace : acl) {
            if (ace.Action == ESecurityAction::Allow &&
                Any(ace.Permissions & EPermission::Read))
            {
                for (auto& subject : ace.Subjects) {
                    allowedReadSubjects.insert(std::move(subject));
                }
            }
        }

        return allowedReadSubjects;
    }

    void BuildOrchid(IYsonConsumer* consumer) const
    {
        BuildYsonFluently(consumer)
            .BeginMap()
                .Item("ready").Value(IsReady())
                .Item("yql_plugin").Value(YqlPlugin_->GetOrchidNode())
                .Item("udf_meta").Value(UdfMetaManager_->GetConfigNode())
                .Item("proto_configs_modification_time").Value(ProtoConfigsModificationTime_)
            .EndMap();
    }

    void EraseNonYtClusters(std::vector<std::pair<TString, TString>>& clusters) const
    {
        auto ytClusterNames = ClusterDirectory_->GetClusterNames();
        THashSet<TString> presentYtClusters(ytClusterNames.begin(), ytClusterNames.end());
        EraseIf(clusters, [&presentYtClusters](const std::pair<TString, TString>& cluster) {
            if (!presentYtClusters.contains(cluster.first)) {
                return true;
            }
            return false;
        });
    }

    void FillCredentials(
        THashMap<TString, THashMap<TString, TString>>& credentials,
        const ::google::protobuf::RepeatedPtrField<TYqlSecret>& secrets,
        const TString& defaultCluster,
        const TString& user)
    {
        THashMap<TString, IClientPtr> queryClients;
        std::vector<TFuture<void>> fillCredentialFutures;

        for (const auto& src : secrets) {
            auto& dst = credentials[src.id()];
            auto ypath = NYPath::TRichYPath(src.ypath());
            auto cluster = ypath.GetCluster().value_or(defaultCluster);
            if (!queryClients.contains(cluster)) {
                queryClients[cluster] = ClusterDirectory_
                    ->GetConnectionOrThrow(cluster)
                    ->CreateNativeClient(NApi::NNative::TClientOptions::FromUser(user));
            }

            auto commonErrorAttributes = std::vector{
                TErrorAttribute("secret_id", src.id()),
                TErrorAttribute("secret_path", src.ypath())
            };

            auto& queryClient = queryClients[cluster];
            if (!Config_->InsecureSecretPathSubjects.empty()) {
                auto allowedReadSubjects = FetchAllowedReadSubjects(
                    queryClient,
                    ypath.GetPath());

                std::vector<std::string> insecureSubjects;

                for (const auto& subject : Config_->InsecureSecretPathSubjects) {
                    if (allowedReadSubjects.contains(subject)) {
                        insecureSubjects.push_back(subject);
                    }
                }

                if (!insecureSubjects.empty()) {
                    THROW_ERROR_EXCEPTION("Found insecure subjects for provided secret")
                        .With(commonErrorAttributes)
                        .With("insecure_subjects", insecureSubjects);
                }
            }

            auto getNodeOptions = NApi::TGetNodeOptions();
            getNodeOptions.Attributes = TAttributeFilter({
                "type",
                "_yqla_secret_category",
                "_yqla_secret_subcategory",
            });

            auto future = queryClient->GetNode(ypath.GetPath(), getNodeOptions)
                .Apply(BIND([
                    queryClient,
                    ypath,
                    commonErrorAttributes
                ] (const TErrorOr<TYsonString>& valueOrError) -> TFuture<TDiscoveredSecret> {
                    if (!valueOrError.IsOK()) {
                        return MakeFuture<TDiscoveredSecret>(TError("Cannot get provided secret")
                            .With(commonErrorAttributes)
                            .With(std::vector<TError>{valueOrError}));
                    }

                    const auto& ysonString = valueOrError.Value();
                    auto node = ConvertTo<INodePtr>(ysonString);

                    TDiscoveredSecret discoveredSecret;

                    if (auto category = node->Attributes().FindYson("_yqla_secret_category")) {
                        discoveredSecret.Category = std::move(category);
                    }

                    if (auto subcategory = node->Attributes().FindYson("_yqla_secret_subcategory")) {
                        discoveredSecret.Subcategory = std::move(subcategory);
                    }

                    // document nodes don't return type attribute via GetNode call
                    if (auto type = node->Attributes().Find<NObjectClient::EObjectType>("type")) {
                        switch (*type) {
                        // just safety precaution in case GetNode behavior
                        // regarding document nodes changes in future
                        case NObjectClient::EObjectType::Document:
                        case NObjectClient::EObjectType::StringNode:
                            discoveredSecret.Content = ysonString;
                            return MakeFuture(std::move(discoveredSecret));

                        case NObjectClient::EObjectType::File:
                            break;

                        default:
                            return MakeFuture(TErrorOr<TDiscoveredSecret>(
                                TError("Unexpected secret node type")
                                    .With(commonErrorAttributes)
                                    .With("node_type", *type)));
                        }

                        return queryClient->CreateFileReader(ypath.GetPath())
                            .Apply(BIND([
                                discoveredSecret = std::move(discoveredSecret)
                            ] (const NApi::IFileReaderPtr& fileReader) mutable {
                                auto contentRef = fileReader->ReadAll();
                                auto contentBuf = contentRef.ToStringBuf();
                                contentBuf.ChopSuffix("\n");

                                discoveredSecret.Content = ConvertToYsonString(contentBuf);

                                return std::move(discoveredSecret);
                            }));
                    }

                    discoveredSecret.Content = ysonString;
                    return MakeFuture(std::move(discoveredSecret));
                })).Apply(BIND([
                    &src,
                    &dst,
                    commonErrorAttributes = std::move(commonErrorAttributes)
                ] (const TDiscoveredSecret& discoveredSecret) -> TFuture<void> {
                    auto safeConvertToString = [](
                        const TYsonString& ysonString,
                        const std::vector<TErrorAttribute>& errorAttributes,
                        auto errorMessage
                    ) -> TErrorOr<TString> {
                        TErrorOr<TString> valueOrError;

                        try {
                            valueOrError = ConvertTo<TString>(ysonString);
                        } catch (const std::exception& exception) {
                            valueOrError = TError(errorMessage, TError::DisableFormat)
                                .With(errorAttributes)
                                .With(std::vector{TError(exception)});
                        }

                        return valueOrError;
                    };

                    auto contentOrError = safeConvertToString(
                        discoveredSecret.Content,
                        commonErrorAttributes,
                        "Cannot convert secret value to string");

                    if (!contentOrError.IsOK()) {
                        return MakeFuture(TError(std::move(contentOrError)));
                    }

                    dst["content"] = contentOrError.Value();

                    std::optional<TString> discoveredCategory;
                    if (discoveredSecret.Category) {
                        auto categoryOrError = safeConvertToString(
                            *discoveredSecret.Category,
                            commonErrorAttributes,
                            "Cannot convert secret category to string");

                        if (!categoryOrError.IsOK()) {
                            return MakeFuture(TError(std::move(categoryOrError)));
                        }

                        discoveredCategory = categoryOrError.Value();
                    }

                    std::optional<TString> discoveredSubcategory;
                    if (discoveredSecret.Subcategory) {
                        auto subcategoryOrError = safeConvertToString(
                            *discoveredSecret.Subcategory,
                            commonErrorAttributes,
                            "Cannot convert secret subcategory to string");

                        if (!subcategoryOrError.IsOK()) {
                            return MakeFuture(TError(std::move(subcategoryOrError)));
                        }

                        discoveredSubcategory = subcategoryOrError.Value();
                    }

                    // TODO(ngc224): Switch back to has_category when the API provides an empty category.
                    if (src.category() || discoveredCategory) {
                        if (src.category() &&
                            discoveredCategory &&
                            src.category() != *discoveredCategory)
                        {
                            auto error = TError("Found mismatch between provided and discovered secret categories")
                                .With(commonErrorAttributes)
                                .With("provided_category", src.category())
                                .With("discovered_category", *discoveredCategory);

                            return MakeFuture(std::move(error));
                        }

                        dst["category"] = src.category()
                            ? src.category()
                            : *discoveredCategory;
                    } else if (
                        auto secretIdBuf = TStringBuf(src.id());
                        secretIdBuf.SkipPrefix("default_")
                    ) {
                        dst["category"] = TString(secretIdBuf);
                    }

                    // TODO(ngc224): Switch back to has_subcategory when the API provides an empty subcategory.
                    if (src.subcategory() || discoveredSubcategory) {
                        if (src.subcategory() &&
                            discoveredSubcategory &&
                            src.subcategory() != *discoveredSubcategory)
                        {
                            auto error = TError("Found mismatch between provided and discovered secret subcategories")
                                .With(commonErrorAttributes)
                                .With("provided_subcategory", src.subcategory())
                                .With("discovered_subcategory", *discoveredSubcategory);

                            return MakeFuture(std::move(error));
                        }

                        dst["subcategory"] = src.subcategory()
                            ? src.subcategory()
                            : *discoveredSubcategory;
                    }

                    return OKFuture;
                }));

            fillCredentialFutures.push_back(std::move(future));
        }

        auto resultFutures = WaitFor(AllSet(std::move(fillCredentialFutures)))
            .ValueOrThrow();

        for (const auto& resultFuture : resultFutures) {
            resultFuture.ThrowOnError();
        }
    }

    void InitYqlVersions()
    {
        std::optional<NYql::TLangVersion> maxVersion;
        if (Config_->MaxSupportedYqlVersion.has_value()) {
            maxVersion = ParseYQLVersion(Config_->MaxSupportedYqlVersion.value());
            if (!maxVersion.has_value()) {
                YT_TLOG_ERROR("Max YQL version set via config or flag is not valid; using default version as maximum available")
                    .With("VersionFromConfig", Config_->MaxSupportedYqlVersion.value());
            }
        }

        const bool allowNotReleased = DynamicConfig_->AllowNotReleasedYqlVersions.value_or(Config_->AllowNotReleasedYqlVersions.value_or(false));
        if (maxVersion.has_value()) {
            maxVersion = std::min(maxVersion.value(), allowNotReleased ? NYql::GetMaxLangVersion() : NYql::GetMaxReleasedLangVersion());
        } else {
            maxVersion = allowNotReleased ? NYql::GetMaxLangVersion() : NYql::GetMaxReleasedLangVersion();
        }


        std::optional<NYql::TLangVersion> defaultVersion;
        if (DynamicConfig_->DefaultYqlUIVersion.has_value()) {
            defaultVersion = ParseYQLVersion(DynamicConfig_->DefaultYqlUIVersion.value());
            if (!defaultVersion.has_value()) {
                YT_TLOG_ERROR("Default UI YQL version set via dynamic config is not valid")
                    .With("VersionFromConfig", DynamicConfig_->DefaultYqlUIVersion.value());
            }
        } else if (Config_->DefaultYqlUIVersion.has_value()) {
            defaultVersion = ParseYQLVersion(Config_->DefaultYqlUIVersion.value());
            if (!defaultVersion.has_value()) {
                YT_TLOG_ERROR("Default UI YQL version set via config or flag is not valid")
                    .With("VersionFromConfig", Config_->DefaultYqlUIVersion.value());
            }
        }
        if (defaultVersion.has_value()) {
            defaultVersion = std::min(defaultVersion.value(), maxVersion.value());
        } else {
            defaultVersion = NYql::MinLangVersion;
        }

        {
            auto guard = WriterGuard(YqlVersionLock_);
            MaxSupportedYqlVersion_ = maxVersion.value();
            NYql::TLangVersionBuffer buffer;
            TStringBuf maxVersionStr;
            YT_VERIFY(NYql::FormatLangVersion(maxVersion.value(), buffer, maxVersionStr));
            MaxSupportedYqlVersionStr_ = maxVersionStr;
            TStringBuf defaultVersionStr;
            YT_VERIFY(NYql::FormatLangVersion(defaultVersion.value(), buffer, defaultVersionStr));
            DefaultYqlUILangVersionStr_ = defaultVersionStr;
        }
        NYql::TLangVersionBuffer logBuffer;
        TStringBuf versionStr;
        YT_VERIFY(NYql::FormatLangVersion(maxVersion.value(), logBuffer, versionStr));
        YT_TLOG_INFO("Maximum supported YQL language version is set")
            .With("MaxSupportedVersion", versionStr);
        YT_VERIFY(NYql::FormatLangVersion(defaultVersion.value(), logBuffer, versionStr));
        YT_TLOG_INFO("Default YQL language version for UI is set")
            .With("DefaultUIVersion", versionStr);
    }
};

////////////////////////////////////////////////////////////////////////////////

IYqlAgentPtr CreateYqlAgent(
    TBootstrap* bootstrap,
    TYqlAgentServerConfigPtr serverConfig,
    TYqlAgentConfigPtr config,
    TYqlAgentDynamicConfigPtr dynamicConfig,
    TClusterDirectoryPtr clusterDirectory,
    TClientDirectoryPtr clientDirectory,
    IInvokerPtr controlInvoker,
    ITokenManagerPtr tokenManager,
    TString agentId)
{
    return New<TYqlAgent>(
        bootstrap,
        std::move(serverConfig),
        std::move(config),
        std::move(dynamicConfig),
        std::move(clusterDirectory),
        std::move(clientDirectory),
        std::move(controlInvoker),
        std::move(tokenManager),
        std::move(agentId));
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NYqlAgent
