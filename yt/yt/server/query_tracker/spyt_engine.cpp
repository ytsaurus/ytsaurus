#include "spyt_engine.h"

#include "config.h"
#include "handler_base.h"

#include <yt/yt/ytlib/api/native/client.h>

#include <yt/yt/ytlib/hive/cluster_directory.h>

#include <yt/yt/ytlib/scheduler/helpers.h>

#include <yt/yt/client/arrow/schema.h>

#include <yt/yt/client/formats/parser.h>

#include <yt/yt/client/table_client/logical_type.h>
#include <yt/yt/client/table_client/schema.h>
#include <yt/yt/client/table_client/value_consumer.h>

#include <yt/yt/library/formats/arrow_helpers.h>
#include <yt/yt/library/formats/arrow_metadata_constants.h>
#include <yt/yt/library/formats/arrow_parser.h>

#include <yt/yt/library/arrow_adapter/public.h>

#include <yt/yt/core/crypto/crypto.h>

#include <yt/yt/core/concurrency/action_queue.h>

#include <yt/yt/core/bus/tcp/config.h>
#include <yt/yt/core/bus/tcp/dispatcher.h>

#include <yt/yt/core/http/client.h>
#include <yt/yt/core/http/helpers.h>
#include <yt/yt/core/http/http.h>

#include <yt/yt/core/json/json_writer.h>
#include <yt/yt/core/json/json_parser.h>

#include <yt/yt/core/ytree/ypath_client.h>
#include <yt/yt/core/ytree/ypath_resolver.h>

#include <library/cpp/yt/string/stream.h>
#include <library/cpp/yt/string/string.h>

#include <library/cpp/iterator/functools.h>

#include <pyspark/sql/connect/proto/base.grpc.pb.h>

#include <contrib/libs/apache/arrow_next/cpp/src/arrow/api.h>
#include <contrib/libs/apache/arrow_next/cpp/src/arrow/ipc/api.h>
#include <contrib/libs/apache/arrow_next/cpp/src/arrow/io/memory.h>

#include <grpcpp/grpcpp.h>

#include <util/generic/guid.h>

#include <util/string/ascii.h>
#include <util/string/subst.h>

namespace NYT::NQueryTracker {

using namespace NQueryTrackerClient;
using namespace NQueryTrackerClient::NRecords;
using namespace NApi;
using namespace NArrow;
using namespace NConcurrency;
using namespace NCrypto;
using namespace NFormats;
using namespace NHiveClient;
using namespace NLogging;
using namespace NRpc;
using namespace NScheduler;
using namespace NTableClient;
using namespace NYPath;
using namespace NYTree;
using namespace NYson;
using namespace spark::connect;

////////////////////////////////////////////////////////////////////////////////

namespace {

TTableSchemaPtr CreateSpytResultSchema(const TArrowSchemaPtr& arrowSchema, const TLogger& Logger)
{
    auto schema = CreateYTTableSchemaFromArrowSchema(arrowSchema);
    auto columns = schema->Columns();
    for (const auto& [index, field] : NFuncTools::Enumerate(arrowSchema->fields())) {
        if (GetArrowMetadataYTType(field) != YTTypeMetadataValueYson) {
            continue;
        }

        auto typeId = field->type()->id();
        if (typeId != arrow20::Type::BINARY && typeId != arrow20::Type::LARGE_BINARY) {
            YT_TLOG_WARNING("Unexpected Arrow type for YSON metadata; keeping inferred column type")
                .With("FieldName", field->name())
                .With("ArrowType", field->type()->ToString());
            continue;
        }

        auto type = SimpleLogicalType(ESimpleLogicalValueType::Any);
        columns[index].SetLogicalType(field->nullable() ? OptionalLogicalType(type) : type);
    }

    return New<TTableSchema>(
        std::move(columns),
        schema->IsStrict(),
        schema->IsUniqueKeys(),
        schema->GetSchemaModification(),
        schema->DeletedColumns());
}

} // namespace

////////////////////////////////////////////////////////////////////////////////

struct TSpytSettings
    : public TYsonStruct
{
    std::optional<std::string> Cluster;

    std::string Proxy;

    std::optional<TYPath> DiscoveryPath;

    THashMap<std::string, std::string> SparkConf;

    THashMap<std::string, std::string> Params;

    std::optional<std::string> Pool;

    std::vector<std::string> Files;

    std::vector<std::string> Jars;

    int NumExecutors;

    int ExecutorCores;

    std::string ExecutorMemory;

    int DriverCores;

    i64 DriverMemory;

    i64 DriverMemoryOverhead;

    bool DriverReuse;

    REGISTER_YSON_STRUCT(TSpytSettings);

    static void Register(TRegistrar registrar)
    {
        registrar.Parameter("cluster", &TThis::Cluster)
            .Default();
        registrar.Parameter("proxy", &TThis::Proxy)
            .Default();
        registrar.Parameter("discovery_path", &TThis::DiscoveryPath)
            .Default();
        registrar.Parameter("spark_conf", &TThis::SparkConf)
            .Default();
        registrar.Parameter("params", &TThis::Params)
            .Default();
        registrar.Parameter("pool", &TThis::Pool)
            .Default();
        registrar.Parameter("files", &TThis::Files)
            .Default();
        registrar.Parameter("jars", &TThis::Jars)
            .Default();
        registrar.Parameter("num_executors", &TThis::NumExecutors)
            .Default(2);
        registrar.Parameter("executor_cores", &TThis::ExecutorCores)
            .Default(1);
        registrar.Parameter("executor_memory", &TThis::ExecutorMemory)
            .Default("4G");
        registrar.Parameter("driver_cores", &TThis::DriverCores)
            .Default(1);
        registrar.Parameter("driver_memory", &TThis::DriverMemory)
            .Default(1536_MBs)
            .GreaterThan(0);
        registrar.Parameter("driver_memory_overhead", &TThis::DriverMemoryOverhead)
            .Default(1_GBs)
            .GreaterThanOrEqual(0);
        registrar.Parameter("driver_reuse", &TThis::DriverReuse)
            .Default(true);

        registrar.Postprocessor([&] (TThis* config) {
            if (config->DiscoveryPath) {
                auto rejectUnsupportedSetting = [] (TStringBuf setting) {
                    THROW_ERROR_EXCEPTION("Setting %Qv is not supported when discovery_path is present", setting);
                };
                if (!config->Files.empty()) {
                    rejectUnsupportedSetting("files");
                }
                if (!config->Jars.empty()) {
                    rejectUnsupportedSetting("jars");
                }
                if (config->Pool) {
                    rejectUnsupportedSetting("pool");
                }
            }
            if (config->Proxy.empty() && config->Cluster) {
                config->Proxy = *config->Cluster;
            }
            for (auto* paths : {&config->Files, &config->Jars}) {
                for (auto& path : *paths) {
                    if (path.contains(',')) {
                        THROW_ERROR_EXCEPTION("Path %v must not contain commas", path);
                    }
                    if (path.starts_with("//")) {
                        path = "yt:/" + path;
                    }
                }
            }
        });
    }
};

DEFINE_REFCOUNTED_TYPE(TSpytSettings);
DECLARE_REFCOUNTED_STRUCT(TSpytSettings);

////////////////////////////////////////////////////////////////////////////////

struct TSpytQueryResult
{
    const bool IsTruncated;
    const TArrowSchemaPtr ArrowSchema;
    const std::vector<std::string> ArrowData;
};

////////////////////////////////////////////////////////////////////////////////

struct IConnectServerLauncher
    : public TRefCounted
{
    virtual std::string GetSessionId() = 0;

    virtual bool TryConnectToExistingSession() = 0;

    virtual void StartDriver() = 0;

    virtual std::string WaitForSparkConnectEndpoint() = 0;

    virtual void Abort() = 0;

    virtual void Detach() = 0;
};

DEFINE_REFCOUNTED_TYPE(IConnectServerLauncher)
DECLARE_REFCOUNTED_STRUCT(IConnectServerLauncher)

////////////////////////////////////////////////////////////////////////////////

class TConnectServerLauncherBase
    : public IConnectServerLauncher
{
protected:
    const TSpytEngineConfigPtr Config_;
    const TSpytSettingsPtr Settings_;
    const std::string User_;
    const NNative::IClientPtr TargetClusterClient_;

    const TLogger Logger;

    std::string SettingsHash_;

    TConnectServerLauncherBase(
        TSpytEngineConfigPtr config,
        TSpytSettingsPtr settings,
        std::string user,
        NNative::IClientPtr clusterClient,
        TLogger logger)
        : Config_(std::move(config))
        , Settings_(std::move(settings))
        , User_(std::move(user))
        , TargetClusterClient_(std::move(clusterClient))
        , Logger(std::move(logger))
    {
        SettingsHash_ = ComputeSettingsHash();
    }

    static const std::string FormatAsUUID(const TGuid& guid)
    {
        TGUID uuid;
        std::copy(guid.Parts32, guid.Parts32 + 4, uuid.dw);
        return uuid.AsUuidString();
    }

private:
    std::string ComputeSettingsHash() const
    {
        TSha256Hasher hasher;
        std::vector<std::string> confKeys;
        confKeys.reserve(Settings_->SparkConf.size());
        for (const auto& kv : Settings_->SparkConf) {
            confKeys.push_back(kv.first);
        }
        std::sort(confKeys.begin(), confKeys.end());
        for (const auto& key : confKeys) {
            hasher.Append(key);
            hasher.Append(Settings_->SparkConf[key]);
        }

        hasher.Append(Settings_->ExecutorMemory);
        hasher.Append(Format("%v;%v;%v;%v",
            Settings_->NumExecutors,
            Settings_->ExecutorCores,
            Settings_->DriverCores,
            Settings_->DriverMemory
        ));
        hasher.Append(User_);
        hasher.Append(BuildYsonStringFluently()
            .BeginMap()
                .Item("pool").Value(Settings_->Pool)
                .Item("files").Value(Settings_->Files)
                .Item("jars").Value(Settings_->Jars)
                .Item("driver_memory_overhead").Value(Settings_->DriverMemoryOverhead)
            .EndMap().AsStringBuf());
        return hasher.GetHexDigestLowerCase();
    }
};

////////////////////////////////////////////////////////////////////////////////

class TStandaloneConnectServerLauncher
    : public TConnectServerLauncherBase
{
public:
    TStandaloneConnectServerLauncher(
        TSpytEngineConfigPtr config,
        TSpytSettingsPtr settings,
        std::string user,
        NNative::IClientPtr clusterClient,
        TLogger logger)
        : TConnectServerLauncherBase(
            std::move(config),
            std::move(settings),
            std::move(user),
            std::move(clusterClient),
            std::move(logger))
        , DriverOperationDescription_(Format("QT Spark connect driver for %v", User_))
    { }

    std::string GetSessionId() override
    {
        // We need to format DriverOperationId as uuid.
        return FormatAsUUID(DriverOperationId_.Underlying());
    }

    bool TryConnectToExistingSession() override
    {
        TListOperationsOptions options;
        options.StateFilter = EOperationState::Running;
        options.UserFilter = User_;
        options.SubstrFilter = DriverOperationDescription_;

        auto listOpsFuture = TargetClusterClient_->ListOperations(options);

        auto result = WaitFor(listOpsFuture)
            .ValueOrThrow();
        if (!result.Operations.empty()) {
            auto operation = result.Operations[0];
            if (!operation.Id) {
                THROW_ERROR_EXCEPTION("Operation doesn't have an Id field")
                    .With("operation", operation);
            }
            auto operationId = *operation.Id;
            auto runningOpSettingsHash = GetAnnotation(operation, "settings_hash");
            if (runningOpSettingsHash) {
                YT_TLOG_DEBUG("An operation already exists for a user")
                    .With("User", User_)
                    .With("RunningOpSettingsHash", *runningOpSettingsHash)
                    .With("SettingsHash", SettingsHash_)
                    .With("OperationId", operationId);
            }
            if (!runningOpSettingsHash || SettingsHash_ != *runningOpSettingsHash) {
                // TODO(atokarew): Should we allow more than one session from a user with different configurations?
                YT_TLOG_DEBUG("Stopping current Spark connect driver operation to launch a new one")
                    .With("User", User_)
                    .With("DriverOperationId", operationId);
                StopDriverOperation(operationId);
                return false;
            }
            DriverOperationId_ = operationId;
            YT_TLOG_DEBUG("Reusing existing driver operation")
                .With("User", User_)
                .With("DriverOperationId", DriverOperationId_);
            return true;
        }
        return false;
    }

    void StartDriver() override
    {
        auto specNode = CreateDriverSpec();
        auto spec = ConvertToYsonString(specNode);
        YT_TLOG_DEBUG("Created Spark connect driver specification")
            .With("DriverSpecification", spec);

        auto opFuture = TargetClusterClient_->StartOperation(EOperationType::Vanilla, spec);
        DriverOperationId_ = WaitFor(opFuture)
            .ValueOrThrow();
        YT_TLOG_DEBUG("Started new Spark connect driver operation")
            .With("User", User_)
            .With("DriverOperationId", DriverOperationId_);
    }

    std::string WaitForSparkConnectEndpoint() override
    {
        std::optional<std::string> endpoint;
        while (!endpoint) {
            TDelayedExecutor::WaitForDuration(Config_->StatusPollPeriod);
            auto operation = WaitFor(TargetClusterClient_->GetOperation(DriverOperationId_))
                .ValueOrThrow();
            if (operation.State && IsOperationFinished(*operation.State)) {
                THROW_ERROR_EXCEPTION("Operation %v with Spark connect endpoint is already in finished state",
                    DriverOperationId_);
            }
            endpoint = GetAnnotation(operation, "spark_connect_endpoint");
        }
        YT_TLOG_DEBUG("Received Spark connect endpoint")
            .With("SparkConnectEndpoint", endpoint);
        return *endpoint;
    }

    void Abort() override
    {
        YT_TLOG_DEBUG("Aborting Spark connect query")
            .With("User", User_)
            .With("DriverOperationId", DriverOperationId_);
    }

    void Detach() override
    {
        if (!Settings_->DriverReuse && DriverOperationId_) {
            StopDriverOperation(DriverOperationId_);
        }
    }

private:
    const std::string DriverOperationDescription_;

    TOperationId DriverOperationId_;

    static std::string QuoteArgument(const std::string& argument)
    {
        return "'" + SubstGlobalCopy(argument, "'", "'\\''") + "'";
    }

    std::string CreateCommand(const std::string& sparkHome, const std::string& sparkDistr) const
    {
        TStringBuilder command;
        if (Config_->UseSquashfs) {
            command.AppendString("./setup-spyt-env.sh --use-squashfs && ");
        } else {
            command.AppendFormat("./setup-spyt-env.sh --spark-home . --spark-distributive %v && ",
                QuoteArgument(sparkDistr + ".tgz"));
        }
        command.AppendString(QuoteArgument(sparkHome + "/bin/spark-submit"));
        auto master = Settings_->Proxy.empty() ? Config_->DefaultCluster : Settings_->Proxy;
        command.AppendFormat(" --master %v", QuoteArgument("ytsaurus://" + master));
        command.AppendString(" --deploy-mode client");
        command.AppendString(" --class org.apache.spark.sql.connect.ytsaurus.SpytConnectServer");
        command.AppendFormat(" --num-executors %v", Settings_->NumExecutors);
        command.AppendFormat(" --executor-cores %v", Settings_->ExecutorCores);
        command.AppendFormat(" --executor-memory %v", QuoteArgument(Settings_->ExecutorMemory));
        command.AppendFormat(" --queue %v", QuoteArgument(Settings_->Pool.value_or(User_)));
        command.AppendFormat(" --name %v", QuoteArgument(Format("Spark connect driver for %v", User_)));
        command.AppendFormat(" --conf spark.ytsaurus.squashfs.enabled=%v", Config_->UseSquashfs);
        command.AppendFormat(" --conf spark.driver.extraJavaOptions='-Djava.net.preferIPv6Addresses=%v'", Config_->PreferIpv6);
        command.AppendFormat(" --conf spark.connect.grpc.binding.port=%v", Config_->GrpcPort);
        command.AppendString(" --conf spark.ytsaurus.arrow.stringToBinary=true");
        for (const auto& confEntry : Settings_->SparkConf) {
            command.AppendFormat(" --conf %v", QuoteArgument(Format("%v=%v", confEntry.first, confEntry.second)));
        }
        auto appendPaths = [&] (TStringBuf option, const std::vector<std::string>& paths) {
            if (paths.empty()) {
                return;
            }
            command.AppendFormat(" %v %v", option, QuoteArgument(JoinToString(paths, TStringBuf(","))));
        };
        appendPaths("--files", Settings_->Files);
        appendPaths("--jars", Settings_->Jars);
        command.AppendString(" --conf \"spark.ytsaurus.driver.operation.id=$YT_OPERATION_ID\" spark-internal");

        return command.Flush();
    }

    std::string GetReleaseType(const std::string& spytVersion) const
    {
        if (spytVersion.contains("alpha") || spytVersion.contains("beta") || spytVersion.contains("rc")) {
            return "pre-releases";
        } else {
            return "releases";
        }
    }

    IMapNodePtr CreateDriverSpec() const
    {
        std::string sparkHome = Config_->UseSquashfs ? "/usr/lib/spark" : "spark";
        std::string sparkDistr = Format("spark-%v-bin-hadoop3", Config_->SparkVersion);
        std::string command = CreateCommand(sparkHome, sparkDistr);

        std::string versionPath{Config_->SparkVersion};
        std::replace(versionPath.begin(), versionPath.end(), '.', '/');

        auto releaseType = GetReleaseType(Config_->SpytVersion);

        TYPath releaseConfigPath = Format("%v/%v/%v/%v",
            Config_->SpytConfigPath,
            releaseType,
            Config_->SpytVersion,
            Config_->SpytLaunchConfFile);
        auto releaseConfig = WaitFor(TargetClusterClient_->GetNode(releaseConfigPath))
            .ValueOrThrow();
        auto globalConfig = WaitFor(TargetClusterClient_->GetNode(Config_->SpytConfigPath + "/global"))
            .ValueOrThrow();
        auto launchConfigNode = PatchNode(ConvertToNode(globalConfig), ConvertToNode(releaseConfig))->AsMap();
        auto getBooleanConf = [&] (const std::string& key, bool defaultValue) {
            auto it = Settings_->SparkConf.find(key);
            if (it == Settings_->SparkConf.end()) {
                return defaultValue;
            }
            return AsciiEqualsIgnoreCase(it->second, "true");
        };
        auto rpcJobProxy = getBooleanConf("spark.ytsaurus.rpc.job.proxy.enabled", true);
        // Reserve memory for the embedded RPC proxy without increasing the JVM heap.
        auto driverMemoryLimit = Settings_->DriverMemory;
        if (rpcJobProxy) {
            driverMemoryLimit += Settings_->DriverMemoryOverhead;
        }
        auto shuffleService = getBooleanConf("spark.ytsaurus.shuffle.enabled", false);
        auto environment = launchConfigNode->GetChildValueOrDefault<THashMap<std::string, std::string>>("environment", {});
        environment["JAVA_HOME"] = launchConfigNode->GetChildValueOrDefault<std::string>("default_cluster_java_home", "/opt/jdk17");
        environment["SPARK_CONF_DIR"] = Config_->UseSquashfs ? "/usr/lib/spyt/conf" : "spyt-package/conf";
        environment["SPARK_USER"] = User_;
        environment["SPARK_YT_RPC_JOB_PROXY_ENABLED"] = rpcJobProxy ? "True" : "False";

        YT_TLOG_DEBUG("Creating Spark connect driver specification")
            .With("SparkVersion", Config_->SparkVersion)
            .With("SpytVersion", Config_->SpytVersion)
            .With("LaunchCommand", command);

        std::vector<std::string> layerPaths;
        std::vector<std::string> filePaths;

        if (Config_->UseSquashfs) {
            auto squashfsLayerPaths = launchConfigNode->GetChildValueOrThrow<std::vector<std::string>>("squashfs_layer_paths");

            layerPaths.reserve(squashfsLayerPaths.size() + 2);
            layerPaths.push_back(Format("//home/spark/spyt/%v/%v/spyt-package.squashfs", releaseType, Config_->SpytVersion));
            layerPaths.push_back(Format("//home/spark/distrib/%v/%v.squashfs", versionPath, sparkDistr));
            layerPaths.insert(layerPaths.end(), squashfsLayerPaths.begin(), squashfsLayerPaths.end());
        } else {
            auto confLayerPaths = launchConfigNode->GetChildValueOrThrow<std::vector<std::string>>("layer_paths");
            layerPaths.reserve(confLayerPaths.size());
            layerPaths.insert(layerPaths.end(), confLayerPaths.begin(), confLayerPaths.end());

            filePaths.reserve(2);
            filePaths.push_back(Format("//home/spark/distrib/%v/%v.tgz", versionPath, sparkDistr));
            if (Config_->SparkVersion.starts_with("3.5")) {
                filePaths.push_back(Format("//home/spark/distrib/%v/spark-connect_2.12-%v.jar", versionPath, Config_->SparkVersion));
            }
        }

        auto confFilePaths = launchConfigNode->GetChildValueOrThrow<std::vector<std::string>>("file_paths");
        filePaths.reserve(filePaths.size() + confFilePaths.size());
        for (size_t i = 0; i < confFilePaths.size(); i++) {
            auto path = confFilePaths[i];
            if (!Config_->UseSquashfs || !path.ends_with("spyt-package.zip")) {
                filePaths.push_back(path);
            }
        }

        return BuildYsonNodeFluently()
            .BeginMap()
                .Item("title").Value(Format("QT Spark connect server for %Qv", User_))
                .Item("annotations").BeginMap()
                    .Item("spark_connect_server_description").Value(DriverOperationDescription_)
                    .Item("settings_hash").Value(SettingsHash_)
                    .Item("is_spark").Value(true)
                .EndMap()
                .Item("issue_temporary_token").Value(true)
                .Item("temporary_token_environment_variable_name").Value("YT_TOKEN")
                .Item("max_failed_job_count").Value(1)
                .Item("fail_on_job_restart").Value(true)
                .OptionalItem("pool", Settings_->Pool)
                .Item("tasks").BeginMap()
                    .Item("driver").BeginMap()
                        .Item("command").Value(command)
                        .Item("job_count").Value(1)
                        .Item("cpu_limit").Value(Settings_->DriverCores)
                        .Item("memory_limit").Value(driverMemoryLimit)
                        .Item("memory_reserve_factor").Value(1.0)
                        .Item("enable_rpc_proxy_in_job_proxy").Value(rpcJobProxy)
                        .DoIf(shuffleService, [&] (auto fluent) {
                            fluent.Item("enable_shuffle_service_in_job_proxy").Value(true);
                        })
                        .Item("layer_paths").DoListFor(layerPaths, [&] (auto fluent, auto item) {
                            fluent.Item().Value(item);
                        })
                        .Item("file_paths").DoListFor(filePaths, [&] (auto fluent, auto item) {
                            fluent.Item().Value(item);
                        })
                        .Item("environment").Value(environment)
                        .DoIf(Settings_->SparkConf.contains("spark.ytsaurus.network.project"), [&] (auto fluent) {
                            fluent
                                .Item("network_project").Value(Settings_->SparkConf["spark.ytsaurus.network.project"]);
                        })
                    .EndMap()
                .EndMap()
            .EndMap()->AsMap();
    }

    std::optional<std::string> GetAnnotation(const TOperation& operation, const std::string& key)
    {
        if (operation.RuntimeParameters) {
            return TryGetString(operation.RuntimeParameters.AsStringBuf(), Format("/annotations/%v", key));
        }
        return std::nullopt;
    }

    void StopDriverOperation(const TOperationId& operationId)
    {
        YT_TLOG_DEBUG("Stopping Spark connect driver operation")
            .With("User", User_)
            .With("DriverOperationId", operationId);
        auto error = WaitFor(TargetClusterClient_->CompleteOperation(operationId));
        if (error.FindMatching(NScheduler::EErrorCode::InvalidOperationState)) {
            // The scheduler only completes running operations. Abort a driver that has yet to start.
            YT_TLOG_DEBUG("Aborting Spark connect driver operation after completion was rejected")
                .With("User", User_)
                .With("DriverOperationId", operationId)
                .With(error);
            error = WaitFor(TargetClusterClient_->AbortOperation(operationId));
        }
        error.ThrowOnError();
    }
};


////////////////////////////////////////////////////////////////////////////////

class TClusterConnectServerLauncher
    : public TConnectServerLauncherBase
{
public:
    TClusterConnectServerLauncher(
        TSpytEngineConfigPtr config,
        TSpytSettingsPtr settings,
        std::string user,
        NNative::IClientPtr clusterClient,
        TLogger logger)
        : TConnectServerLauncherBase(
            std::move(config),
            std::move(settings),
            std::move(user),
            std::move(clusterClient),
            std::move(logger))
        , HttpClient_(CreateClient(Config_->HttpClient, NYT::NBus::NTcp::TDispatcher::Get()->GetXferPoller()))
        , Headers_(New<NHttp::THeaders>())
    {
        auto discoveryValues = GetDiscoveryValues({"rest", "operation"});
        SparkMasterConnectEndpoint_ = std::format("http://{}/v1/submissions/spytConnectServer", discoveryValues[0]);
        SparkMasterKillDriverEndpoint_ = std::format("http://{}/v1/submissions/kill/", discoveryValues[0]);
        SessionId_ = FormatAsUUID(TGuid::FromString(discoveryValues[1]));

        Headers_->Add("Content-Type", "application/json");
    }

    std::string GetSessionId() override
    {
        return SessionId_;
    }

    bool TryConnectToExistingSession() override
    {
        auto response = WaitFor(HttpClient_->Get(std::format("{}?user={}", SparkMasterConnectEndpoint_, User_)))
            .ValueOrThrow();
        ValidateStatusCode(response, NHttp::EStatusCode::OK);
        auto responseNode = ParseJson(response->ReadAll());
        auto apps = responseNode->AsMap()->GetChildValueOrThrow<IListNodePtr>("apps")->GetChildren();
        if (apps.size() == 0) {
            return false;
        }
        for (const auto& runningApp : apps) {
            auto settingsHash = runningApp->AsMap()->GetChildValueOrDefault<std::string>("settingsHash", "");
            if (settingsHash == SettingsHash_) {
                UpdateFieldsFromResponse(runningApp);
                YT_TLOG_DEBUG("Reusing existing Spark connect driver")
                    .With("User", User_)
                    .With("DriverId", *DriverId_);
            } else {
                auto runningDriverId = runningApp->AsMap()->GetChildValueOrThrow<std::string>("driverId");
                YT_TLOG_DEBUG("Settings hashes are different, will stop an existing driver and launch a new one")
                    .With("OldSettingsHash", settingsHash)
                    .With("NewSettingsHash", SettingsHash_)
                    .With("OldDriverId", runningDriverId);
                StopDriver(runningDriverId);
            }
        }

        return GrpcEndpoint_ ? true : false;
    }

    void StartDriver() override
    {
        auto token = IssueToken();
        auto requestBodyString = CreateStartConnectServerRequest(token);
        auto requestBody = TSharedRef::FromString(requestBodyString);
        auto response = WaitFor(HttpClient_->Post(SparkMasterConnectEndpoint_, requestBody, Headers_))
            .ValueOrThrow();
        ValidateStatusCode(response, NHttp::EStatusCode::OK);
        auto responseNode = ParseJson(response->ReadAll());
        UpdateFieldsFromResponse(responseNode);
        YT_TLOG_DEBUG("Started new Spark connect driver in inner cluster")
            .With("User", User_)
            .With("DiscoveryPath", Settings_->DiscoveryPath)
            .With("Endpoint", *GrpcEndpoint_)
            .With("DriverId", *DriverId_);
    }

    std::string WaitForSparkConnectEndpoint() override
    {
        return *GrpcEndpoint_;
    }

    void Abort() override
    {
        YT_TLOG_DEBUG("Aborting Spark connect query")
            .With("User", User_)
            .With("DiscoveryPath", Settings_->DiscoveryPath)
            .With("DriverId", DriverId_);
    }

    void Detach() override
    {
        if (!Settings_->DriverReuse && DriverId_) {
            StopDriver(*DriverId_);
        }
    }

private:
    const NHttp::IClientPtr HttpClient_;
    const NHttp::THeadersPtr Headers_;

    std::string SparkMasterConnectEndpoint_;
    std::string SparkMasterKillDriverEndpoint_;
    std::string SessionId_;
    std::optional<std::string> GrpcEndpoint_;
    std::optional<std::string> DriverId_;

    std::string IssueToken() const
    {
        auto options = TIssueTemporaryTokenOptions{ .ExpirationTimeout = Config_->TokenExpirationTimeout };
        auto attributes = CreateEphemeralAttributes();
        attributes->Set("responsible", "query_tracker");
        YT_TLOG_DEBUG("Requesting token")
            .With("User", User_);
        auto result = WaitFor(TargetClusterClient_->IssueTemporaryToken(User_, attributes, options))
            .ValueOrThrow();
        auto token = result.Token;
        YT_TLOG_DEBUG("Token received")
            .With("User", User_);
        return token;
    }

    std::vector<std::string> GetDiscoveryValues(const std::vector<std::string>& keys)
    {
        auto path = Format("%v/discovery", Settings_->DiscoveryPath);
        auto discovery = WaitFor(TargetClusterClient_->GetNode(path))
            .ValueOrThrow();

        auto discoveryNode = ConvertTo<IMapNodePtr>(discovery);

        std::vector<std::string> values;
        values.reserve(keys.size());

        for (const auto& key: keys) {
            auto childNode = discoveryNode->GetChildValueOrThrow<IMapNodePtr>(key);
            if (childNode->GetKeys().size() != 1) {
                THROW_ERROR_EXCEPTION("SPYT discovery path should have exactly one %Qv element", key);
            }
            values.push_back(childNode->GetKeys()[0]);
        }
        return values;
    }

    std::string CreateStartConnectServerRequest(const std::string& token)
    {
        auto requestBody = BuildYsonNodeFluently()
            .BeginMap()
                .Item("action").Value("StartConnectServerRequest")
                .Item("driverMemory").Value(Settings_->DriverMemory)
                .Item("numExecutors").Value(Settings_->NumExecutors)
                .Item("executorCores").Value(Settings_->ExecutorCores)
                .Item("executorMemory").Value(Settings_->ExecutorMemory)
                .Item("grpcPortStart").Value(Config_->GrpcPort)
                .Item("sparkConf").DoMap([&] (auto fluent) {
                    for (const auto& kv : Settings_->SparkConf) {
                        fluent.Item(kv.first).Value(kv.second);
                    }
                    fluent
                        .Item("spark.hadoop.yt.user").Value(User_)
                        .Item("spark.hadoop.yt.token").Value(token)
                        .Item("spark.app.name").Value(Format("Spark connect server for %Qv", User_))
                        .Item("spark.ytsaurus.arrow.stringToBinary").Value("true")
                        .Item("spark.ytsaurus.connect.settings.hash").Value(SettingsHash_);
                })
            .EndMap();
        return ConvertToJson(requestBody);
    }

    static INodePtr ParseJson(const TSharedRef& data)
    {
        TMemoryInput stream(data.Begin(), data.Size());
        auto factory = NYTree::CreateEphemeralNodeFactory();
        auto builder = NYTree::CreateBuilderFromFactory(factory.get());
        auto config = New<NJson::TJsonFormatConfig>();
        NJson::ParseJson(&stream, builder.get(), config);
        return builder->EndTree();
    }

    static std::string ConvertToJson(const INodePtr& ysonNode)
    {
        std::string result;
        TStdStringOutput resultOutput(result);
        auto jsonWriter = NJson::CreateJsonConsumer(&resultOutput);
        Serialize(ysonNode, jsonWriter.get());
        jsonWriter->Flush();
        return result;
    }

    static void ValidateStatusCode(const NHttp::IResponsePtr& response, NHttp::EStatusCode expected)
    {
        if (response->GetStatusCode() != expected) {
            THROW_ERROR_EXCEPTION(
                "Unexpected HTTP status code from Spark Master: expected %Qlv, actual %Qlv",
                expected,
                response->GetStatusCode())
                    .With("response_body", response->ReadAll().ToStringBuf());
        }
    }

    void UpdateFieldsFromResponse(const INodePtr& responseNode)
    {
        auto responseMap = responseNode->AsMap();
        GrpcEndpoint_ = responseMap->GetChildValueOrThrow<std::string>("endpoint");
        DriverId_ = responseMap->GetChildValueOrThrow<std::string>("driverId");
    }

    void StopDriver(const std::string& driverId)
    {
        YT_TLOG_DEBUG("Stopping Spark connect driver operation")
            .With("User", User_)
            .With("DiscoveryPath", Settings_->DiscoveryPath)
            .With("DriverId", driverId);
        auto response = WaitFor(HttpClient_->Post(SparkMasterKillDriverEndpoint_ + driverId, TSharedRef::MakeEmpty()))
            .ValueOrThrow();
        ValidateStatusCode(response, NHttp::EStatusCode::OK);
    }
};

////////////////////////////////////////////////////////////////////////////////

class TSpytQueryHandler
    : public TQueryHandlerBase
{
public:
    TSpytQueryHandler(
        const IClientPtr& stateClient,
        const TYPath& stateRoot,
        const IInvokerPtr& controlInvoker,
        const TSpytEngineConfigPtr& config,
        const TActiveQuery& activeQuery,
        const TClusterDirectoryPtr& clusterDirectory)
        : TQueryHandlerBase(stateClient, stateRoot, controlInvoker, config, activeQuery)
        , Settings_(ConvertTo<TSpytSettingsPtr>(SettingsNode_))
        , Config_(config)
        , Cluster_(Settings_->Cluster.value_or(Config_->DefaultCluster))
        , NativeConnection_(clusterDirectory->GetConnectionOrThrow(Cluster_))
        , TargetClusterClient_(NativeConnection_->CreateNativeClient(NNative::TClientOptions::FromUser(activeQuery.User)))

        , GrpcContext_(std::make_unique<grpc::ClientContext>())
    {
        if (Settings_->DiscoveryPath) {
            ServerLauncher_ = New<TClusterConnectServerLauncher>(
                config,
                Settings_,
                User_,
                TargetClusterClient_,
                Logger);
            YT_TLOG_DEBUG("Discovery path is set in settings, Spark inner cluster will be used")
                .With("DiscoveryPath", Settings_->DiscoveryPath);
        } else {
            ServerLauncher_ = New<TStandaloneConnectServerLauncher>(
                config,
                Settings_,
                User_,
                TargetClusterClient_,
                Logger);
            YT_TLOG_DEBUG("Discovery path is not set, a separate operation for connect server will be launched or reused");
        }
    }

    void Start() override
    {
        YT_TLOG_DEBUG("Starting Spark connect query")
            .With("Query", Query_);
        OnQueryStarted();
        AsyncQueryResult_ = BIND(&TSpytQueryHandler::Execute, MakeStrong(this))
            .AsyncVia(GetCurrentInvoker())
            .Run();
        AsyncQueryResult_.Subscribe(BIND(&TSpytQueryHandler::OnSpytConnectResponse, MakeWeak(this))
            .Via(GetCurrentInvoker()));
    }

    void Abort() override
    {
        ServerLauncher_->Abort();
        AsyncQueryResult_.Cancel(TError("Query aborted"));
        // After Abort() call there is Detach() call always.
    }

    void Detach() override
    {
        YT_TLOG_DEBUG("Detaching Spark connect query")
            .With("User", User_);
        Detached_ = true;
        AsyncQueryResult_.Cancel(TError("Query detached"));
        CancelQuery();
        try {
            ServerLauncher_->Detach();
        } catch (const std::exception& ex) {
            YT_TLOG_WARNING("Failed to stop Spark connect driver while detaching query")
                .With("User", User_)
                .With(ex);
        }
    }

private:
    const TSpytSettingsPtr Settings_;
    const TSpytEngineConfigPtr Config_;
    const std::string Cluster_;
    const NNative::IConnectionPtr NativeConnection_;
    const NNative::IClientPtr TargetClusterClient_;
    const std::unique_ptr<grpc::ClientContext> GrpcContext_;

    IConnectServerLauncherPtr ServerLauncher_;
    TFuture<TSpytQueryResult> AsyncQueryResult_;
    bool Detached_ = false;

    std::string PrepareSession()
    {
        if (!ServerLauncher_->TryConnectToExistingSession()) {
            try {
                YT_TLOG_DEBUG("Starting session");
                ServerLauncher_->StartDriver();
            } catch (const std::exception& ex) {
                YT_TLOG_ERROR("Caught error while preparing session")
                    .With(ex);
                throw;
            }
        }
        return ServerLauncher_->WaitForSparkConnectEndpoint();
    }

    TSpytQueryResult SubmitQuery(const std::string& endpoint)
    {
        auto sessionId = ServerLauncher_->GetSessionId();
        ExecutePlanRequest request;
        request.set_client_type("YTsaurus Query Tracker");
        request.set_session_id(sessionId);
        auto user_context = request.mutable_user_context();
        user_context->set_user_id(User_);
        user_context->set_user_name(User_);

        auto limit = request.mutable_plan()->mutable_root()->mutable_limit();
        limit->set_limit(Config_->RowCountLimit + 1);
        auto sql = limit->mutable_input()->mutable_sql();
        sql->set_query(Query_);
        auto sqlArgs = sql->mutable_args();

        for (const auto &[name, value] : Settings_->Params) {
            Expression_Literal valueLiteral;
            valueLiteral.set_string(value);
            sqlArgs->emplace(std::move(name), std::move(valueLiteral));
        }

        YT_TLOG_DEBUG("Created gRPC request for executing a plan")
            .With("ExecutePlanRequest", request.DebugString());

        // TODO(babenko): migrate to std::string
        auto channel = grpc::CreateChannel(TString(endpoint), grpc::InsecureChannelCredentials());
        auto service = SparkConnectService::NewStub(channel);

        auto responseReader = service->ExecutePlan(GrpcContext_.get(), request);
        ExecutePlanResponse responsePart;
        i64 rowCount = 0;
        std::vector<std::string> arrowData;
        std::optional<TArrowSchemaPtr> arrowSchema;
        while (responseReader->Read(&responsePart)) {
            if (responsePart.has_arrow_batch()) {
                auto data = responsePart.arrow_batch().Getdata();
                arrowData.push_back(data);
                rowCount += responsePart.arrow_batch().Getrow_count();
                if (!arrowSchema) {
                    std::string strData = data;
                    auto buf = std::make_shared<arrow20::Buffer>(strData);
                    arrow20::io::BufferReader arrowBufferReader{buf};
                    auto ipcReaderResult = arrow20::ipc::RecordBatchStreamReader::Open(&arrowBufferReader);
                    if (ipcReaderResult.ok()) {
                        auto ipcReader = ipcReaderResult.ValueOrDie();
                        arrowSchema = ipcReader->schema();
                    } else {
                        THROW_ERROR_EXCEPTION("An error has occured during arrow schema reading")
                            .With("error", ipcReaderResult.status().ToString());
                    }
                }
            }
        }

        auto status = responseReader->Finish();

        if (!status.ok()) {
            THROW_ERROR_EXCEPTION("gRPC request failed")
                .With("status", static_cast<i32>(status.error_code()))
                .With("message", status.error_message());
        }

        if (!arrowSchema) {
            THROW_ERROR_EXCEPTION("Result does not contain a schema, probably there was an error");
        }

        return TSpytQueryResult{
            .IsTruncated = rowCount > Config_->RowCountLimit,
            .ArrowSchema = *arrowSchema,
            .ArrowData = std::move(arrowData)
        };
    }

    void CancelQuery()
    {
        YT_TLOG_DEBUG("Cancelling gRPC request for query");
        GrpcContext_->TryCancel();
    }

    TSpytQueryResult Execute()
    {
        std::string endpoint = PrepareSession();
        try {
            return SubmitQuery(endpoint);
        } catch (const std::exception& ex) {
            YT_TLOG_DEBUG("Caught error while executing query")
                .With(ex);
            throw;
        }
    }

    void OnSpytConnectResponse(const TErrorOr<TSpytQueryResult>& queryResultOrError)
    {
        // After detach, Query Tracker owns the query's final state, including lease-loss errors.
        if (Detached_) {
            return;
        }

        if (!queryResultOrError.IsOK()) {
            OnQueryFailed(queryResultOrError);
            return;
        }

        auto result = queryResultOrError.Value();

        auto tableSchema = CreateSpytResultSchema(result.ArrowSchema, Logger);

        TBuildingValueConsumer valueConsumer(tableSchema, Logger, true);
        auto parser = CreateParserForArrow(&valueConsumer);
        YT_TLOG_DEBUG("Processing response arrow batches")
            .With("ArrowBatchesNum", result.ArrowData.size());
        for (size_t i = 0; i < result.ArrowData.size(); i++) {
            parser->Read(result.ArrowData[i]);
        }
        parser->Finish();

        std::vector<TUnversionedRow> rows = valueConsumer.GetRows();
        if (std::ssize(rows) > Config_->RowCountLimit) {
            rows.pop_back();
        }

        OnQueryCompleted({TRowset{
            .Rowset = CreateRowset(valueConsumer.GetSchema(), MakeSharedRange(rows)),
            .IsTruncated = result.IsTruncated,
        }});
    }
};

////////////////////////////////////////////////////////////////////////////////

class TProxySpytEngineProvider
    : public IProxyEngineProvider
{
public:
    TProxySpytEngineProvider(IClientPtr stateClient)
        : StateClient_(std::move(stateClient))
    { }

    TYsonString GetEngineInfo([[maybe_unused]] IMapNodePtr settingsMap) override
    {
        return EngineInfo_;
    }

    TYsonString GetDeclaredParametersInfo([[maybe_unused]] const std::string& query,[[maybe_unused]] const TYsonString& settings) override
    {
        return TYsonString();
    }

    void Reconfigure(const TSpytProxyConfigPtr& config)
    {
        std::vector<std::string> clustersWithSpyt;
        auto spytDistribExists = WaitFor(StateClient_->NodeExists("//home/spark"))
            .ValueOrThrow();
        if (spytDistribExists) {
            auto stateClusterName = WaitFor(StateClient_->GetClusterName())
                .ValueOrThrow();
            if (stateClusterName) {
                clustersWithSpyt.push_back(*stateClusterName);
            }
        }
        clustersWithSpyt.reserve(clustersWithSpyt.size() + config->Clusters.size());
        clustersWithSpyt.insert(
            clustersWithSpyt.end(),
            config->Clusters.begin(),
            config->Clusters.end());

        if (!clustersWithSpyt.empty()) {
            EngineInfo_ = BuildYsonStringFluently()
                .BeginMap()
                    .Item("clusters").DoListFor(clustersWithSpyt, [&] (auto fluent, auto item) {
                        fluent.Item().Value(item);
                    })
                    .Item("default_settings").Value(config->DefaultSettings)
                .EndMap();
        } else {
            EngineInfo_ = TYsonString();
        }
    }

private:
    const IClientPtr StateClient_;
    TYsonString EngineInfo_;
};

DEFINE_REFCOUNTED_TYPE(TProxySpytEngineProvider);
DECLARE_REFCOUNTED_CLASS(TProxySpytEngineProvider);

////////////////////////////////////////////////////////////////////////////////

class TSpytEngine
    : public IQueryEngine
{
public:
    TSpytEngine(IClientPtr stateClient, TYPath stateRoot)
        : StateClient_(std::move(stateClient))
        , StateRoot_(std::move(stateRoot))
        , ControlQueue_(New<TActionQueue>("SpytConnectEngineControl"))
        , ClusterDirectory_(DynamicPointerCast<NNative::IConnection>(StateClient_->GetConnection())->GetClusterDirectory())
        , ProxyEngineProvider_(New<TProxySpytEngineProvider>(StateClient_))
    { }

    bool IsSafeToRestartQuery() const override
    {
        return false;
    }

    IQueryHandlerPtr StartOrAttachQuery(TActiveQuery activeQuery) override
    {
        const auto& sparkVersion = Config_->SparkVersion;
        bool sparkVersionSupported = sparkVersion.starts_with("3.5") || sparkVersion.starts_with("4.");
        if (sparkVersion.empty() || !sparkVersionSupported) {
            THROW_ERROR_EXCEPTION("Spark version should not be empty, and only 3.5.x and 4.x are supported");
        }
        if (Config_->SpytVersion.empty()) {
            THROW_ERROR_EXCEPTION("SPYT version should not be empty");
        }
        return New<TSpytQueryHandler>(
            StateClient_,
            StateRoot_,
            ControlQueue_->GetInvoker(),
            Config_,
            activeQuery,
            ClusterDirectory_);
    }

    void Reconfigure(const TEngineConfigBasePtr& config) override
    {
        Config_ = DynamicPointerCast<TSpytEngineConfig>(config);
        ProxyEngineProvider_->Reconfigure(Config_->ProxyConfig);
    }

    std::optional<IProxyEngineProviderPtr> GetProxyEngineProvider() override
    {
        return ProxyEngineProvider_;
    }

private:
    const IClientPtr StateClient_;
    const TYPath StateRoot_;
    const TActionQueuePtr ControlQueue_;
    const TClusterDirectoryPtr ClusterDirectory_;
    const TProxySpytEngineProviderPtr ProxyEngineProvider_;

    TSpytEngineConfigPtr Config_;
};

////////////////////////////////////////////////////////////////////////////////

IQueryEnginePtr CreateSpytEngine(IClientPtr stateClient, TYPath stateRoot)
{
    return New<TSpytEngine>(
        std::move(stateClient),
        std::move(stateRoot));
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NQueryTracker
