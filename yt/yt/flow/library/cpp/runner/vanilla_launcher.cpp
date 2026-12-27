#include "vanilla_launcher.h"

#include "vanilla_defaults.h"

#include "config.h"

#include <yt/yt/flow/library/cpp/common/spec.h>

#include <yt/yt/flow/library/cpp/companion/client/config.h>

#include <yt/yt/flow/library/cpp/controller/config.h>

#include <yt/yt/flow/library/cpp/vanilla/current_operation.h>
#include <yt/yt/flow/library/cpp/vanilla/files.h>
#include <yt/yt/flow/library/cpp/vanilla/spec.h>

#include <yt/yt/flow/library/cpp/pipeline_helpers/pipeline.h>

#include <yt/yt/flow/library/cpp/native_client/public.h>

#include <yt/yt/client/api/client.h>

#include <yt/yt/client/cache/cache.h>
#include <yt/yt/client/cache/rpc.h>

#include <yt/yt/client/scheduler/operation_id_or_alias.h>

#include <yt/yt/client/security_client/acl.h>
#include <yt/yt/client/security_client/public.h>

#include <yt/yt/client/object_client/public.h>

#include <yt/yt/core/concurrency/scheduler_api.h>

#include <yt/yt/core/logging/config.h>
#include <yt/yt/core/logging/log.h>

#include <yt/yt/core/misc/collection_helpers.h>

#include <yt/yt/core/ytree/convert.h>
#include <yt/yt/core/ytree/ephemeral_node_factory.h>
#include <yt/yt/core/ytree/fluent.h>
#include <yt/yt/core/ytree/ypath_client.h>

#include <yt/yt/library/auth/auth.h>

#include <library/cpp/yt/containers/enum_indexed_array.h>

#include <util/generic/size_literals.h>

#include <util/string/cast.h>

#include <util/system/env.h>
#include <util/system/execpath.h>
#include <util/system/fstat.h>
#include <util/system/tempfile.h>

#include <sys/stat.h>

#include <util/stream/file.h>

#ifdef _linux_
    #include <link.h>
#endif

#include <algorithm>
#include <array>
#include <cstdlib>
#include <set>

namespace NYT::NFlow {

using namespace NConcurrency;
using namespace NSecurityClient;
using namespace NYTree;
using namespace NYson;

////////////////////////////////////////////////////////////////////////////////

namespace {

////////////////////////////////////////////////////////////////////////////////

// Values are the documented YT_PORT_<i> indices. New ports must be appended.
DEFINE_ENUM(EVanillaPort,
    ((NodeRpc)             (0))
    ((NodeMonitoring)      (1))
    ((CompanionRpc)        (2))
    ((CompanionMonitoring) (3))
);

struct TVanillaPortDescriptor
{
    int DefaultPort;
    void (*SetPort)(TFlowNodeConfig* config, int port);
};

NCompanion::TCompanionConfig* GetOrCreateCompanionConfig(TFlowNodeConfig* config)
{
    if (!config->Companion) {
        config->Companion = New<NCompanion::TCompanionConfig>();
    }
    return config->Companion.Get();
}

// Network-isolated jobs use fixed ports outside the privileged and ephemeral ranges.
// The monitoring resolver can target a known port there.
// clang-format off
constexpr TEnumIndexedArray<EVanillaPort, TVanillaPortDescriptor> VanillaPorts = {
    {EVanillaPort::NodeRpc, {10080, [] (TFlowNodeConfig* config, int port) {
        config->RpcPort = port;
        config->BusServer->Port = port;
    }}},
    {EVanillaPort::NodeMonitoring, {10081, [] (TFlowNodeConfig* config, int port) {
        config->MonitoringPort = port;
    }}},
    {EVanillaPort::CompanionRpc, {10082, [] (TFlowNodeConfig* config, int port) {
        GetOrCreateCompanionConfig(config)->Port = port;
    }}},
    {EVanillaPort::CompanionMonitoring, {10083, [] (TFlowNodeConfig* config, int port) {
        GetOrCreateCompanionConfig(config)->MonitoringPort = port;
    }}},
};
// clang-format on

constexpr int GetPortCountThrough(EVanillaPort port)
{
    return ToUnderlying(port) + 1;
}

// Respect explicitly configured ports, including a zero monitoring port.
THashMap<std::string, int> BuildFixedCompanionPorts(const NCompanion::TCompanionConfigPtr& companion = nullptr)
{
    THashMap<std::string, int> ports;
    auto addDefault = [&] (const std::string& key, EVanillaPort port) {
        if (!companion || !companion->IsSet(key)) {
            ports.emplace(key, VanillaPorts[port].DefaultPort);
        }
    };
    addDefault("port", EVanillaPort::CompanionRpc);
    addDefault("monitoring_port", EVanillaPort::CompanionMonitoring);
    return ports;
}

////////////////////////////////////////////////////////////////////////////////

// In-job file names for the binary and the node config; also the keys under vanilla/files.
constexpr TStringBuf BinaryFileName = "flow_server";
constexpr TStringBuf NodeConfigFileName = "node_config";

constexpr TStringBuf SharedLibrariesDirName = "flow_libraries";
// Relative to the job sandbox: $ORIGIN would resolve through the sandbox symlink of the binary.
constexpr TStringBuf SharedLibrariesSearchPath = "./flow_libraries";

constexpr std::array<TStringBuf, 8> SystemLibraryDirs = {
    "/lib/",
    "/lib32/",
    "/lib64/",
    "/libx32/",
    "/usr/lib/",
    "/usr/lib32/",
    "/usr/lib64/",
    "/usr/libx32/",
};

constexpr std::array<TStringBuf, 2> VdsoSonames = {
    "linux-vdso.so.1",
    "linux-gate.so.1",
};

// Default task limits applied when the config leaves them unset (controllers and workers share these).
constexpr i64 DefaultMemoryLimit = 18_GB;
constexpr int DefaultCpuLimit = 6;

const NLogging::TLogger Logger("FlowVanillaLauncher");

// Resolves a client through the clients cache, which is keyed by cluster URL.
NApi::IClientPtr GetClusterClient(
    const NClient::NCache::IClientsCachePtr& clientsCache,
    const std::string& cluster,
    const std::optional<std::string>& proxyRole)
{
    auto clusterUrl = proxyRole && !proxyRole->empty()
        ? Format("%v/%v", cluster, *proxyRole)
        : cluster;
    auto client = clientsCache->GetClient(clusterUrl);
    THROW_ERROR_EXCEPTION_UNLESS(client,
        "Clients cache returned no client for cluster %Qv",
        clusterUrl);
    return client;
}

void ShutdownPriorVanillaOperation(
    const TFlowExecuteTarget& pipelineTarget,
    const NYPath::TYPath& pipelinePath,
    TDuration waitTimeout,
    const NClient::NCache::IClientsCachePtr& clientsCache)
{
    const auto& pipelineClient = pipelineTarget.Client;
    auto pipelineExists = WaitFor(pipelineClient->NodeExists(pipelinePath)).ValueOrThrow();
    if (!pipelineExists) {
        return;
    }
    auto prior = ReadVanillaOperationManifest(pipelineClient, pipelinePath);
    if (!prior) {
        return;
    }
    auto opClient = GetClusterClient(clientsCache, prior->Cluster, prior->ProxyRole);

    NScheduler::TOperationIdOrAlias opIdOrAlias{TString(prior->Alias)};
    NApi::TGetOperationOptions getOpts;
    getOpts.Attributes = THashSet<std::string>{"state", "id"};
    // A running operation's alias only resolves through scheduler runtime state.
    getOpts.IncludeRuntime = true;
    NApi::TOperation opInfo;
    try {
        opInfo = WaitFor(opClient->GetOperation(opIdOrAlias, getOpts)).ValueOrThrow();
    } catch (const std::exception& ex) {
        YT_TLOG_INFO("Prior vanilla operation lookup failed")
            .With("Alias", prior->Alias)
            .With(ex);
        return;
    }
    if (!opInfo.State || IsVanillaOperationStateTerminal(*opInfo.State)) {
        return;
    }
    bool graceful = IsGracefulUpdateFromEnv();
    YT_TLOG_INFO("Shutting down prior vanilla operation")
        .With("Alias", prior->Alias)
        .With("OperationId", opInfo.Id)
        .With("State", *opInfo.State)
        .With("Graceful", graceful);
    if (graceful) {
        SetTargetPipelineState(pipelineTarget, pipelinePath, EPipelineState::Stopped);
        WaitPipelineState(pipelineTarget, pipelinePath, EPipelineState::Stopped, waitTimeout);
    } else {
        SetTargetPipelineState(pipelineTarget, pipelinePath, EPipelineState::Paused);
        WaitPipelineState(pipelineTarget, pipelinePath, EPipelineState::Paused, waitTimeout);
    }
    WaitFor(opClient->AbortOperation(opIdOrAlias)).ThrowOnError();
}

constexpr int MaxReportedMissingSubjects = 10;

void PreflightVanillaOperationAcl(
    const NApi::IClientPtr& runtimeClient,
    const std::string& runtimeCluster,
    const TSerializableAccessControlList& acl)
{
    if (acl.Entries.empty()) {
        return;
    }

    auto aclNode = ConvertToNode(acl);
    NApi::TCheckPermissionByAclOptions options;
    options.IgnoreMissingSubjects = true;

    std::set<std::string> missingSubjects;
    try {
        for (auto permission : {EPermission::Read, EPermission::Manage, EPermission::Administer}) {
            auto result = WaitFor(runtimeClient->CheckPermissionByAcl(/*user*/ std::nullopt, permission, aclNode, options))
                .ValueOrThrow();
            missingSubjects.insert(result.MissingSubjects.begin(), result.MissingSubjects.end());
        }
    } catch (const std::exception& ex) {
        THROW_ERROR_EXCEPTION("Cannot use vanilla operation ACL on runtime cluster %Qv: ACL check failed",
            runtimeCluster)
            .With(TError(ex));
    }

    if (!missingSubjects.empty()) {
        std::vector<std::string> reportedSubjects(
            missingSubjects.begin(),
            std::next(missingSubjects.begin(), std::min<int>(std::ssize(missingSubjects), MaxReportedMissingSubjects)));
        THROW_ERROR_EXCEPTION("Cannot use vanilla operation ACL on runtime cluster %Qv: subjects %v do not exist there",
            runtimeCluster,
            reportedSubjects)
            .With("missing_subject_count", missingSubjects.size());
    }
}

//! Logging config for a vanilla job: a rotated, zstd-compressed info-level log under the job
//! sandbox's `logs/` directory so a job-shell user sees the full controller/worker history, and
//! the same info-level stream mirrored to stderr. The job stderr is size-capped by YT (head plus
//! tail), yet it is the only artifact that survives the operation — the sandbox is discarded —
//! so it must carry the pipeline history, not just crash traces.
NLogging::TLogManagerConfigPtr BuildVanillaJobLoggingConfig()
{
    // Chatty infrastructure categories: their info-level stream is dropped so the log budget
    // holds pipeline history, but their errors still reach stderr.
    const std::vector<std::string> chattyCategories{
        "BufferMetrics",
        "Bus",
        "Concurrency",
        "Dns",
        "Jaeger",
        "Monitoring",
        "Net",
        "Profiling",
        "QueryClient",
        "RpcClient",
        "RpcProxyClient",
        "RpcServer",
        "Solomon",
    };
    // clang-format off
    auto node = BuildYsonNodeFluently()
        .BeginMap()
            .Item("writers").BeginMap()
                .Item("stderr").BeginMap()
                    .Item("type").Value("stderr")
                    .Item("format").Value("plain_text")
                .EndMap()
                .Item("file").BeginMap()
                    .Item("type").Value("file")
                    .Item("file_name").Value("logs/flow.log")
                    // Compress rotated segments: a few GB of zstd holds a long history.
                    .Item("enable_compression").Value(true)
                    .Item("compression_method").Value("zstd")
                    .Item("rotation_policy").BeginMap()
                        // Rotate at 256 MB (uncompressed); keep up to 4 GB of compressed segments.
                        .Item("max_segment_size").Value(256_MB)
                        .Item("max_total_size_to_keep").Value(4_GB)
                    .EndMap()
                .EndMap()
            .EndMap()
            .Item("rules").BeginList()
                .Item().BeginMap()
                    .Item("min_level").Value("info")
                    .Item("exclude_categories").Value(chattyCategories)
                    .Item("writers").BeginList()
                        .Item().Value("file")
                        .Item().Value("stderr")
                    .EndList()
                .EndMap()
                .Item().BeginMap()
                    .Item("min_level").Value("error")
                    .Item("include_categories").Value(chattyCategories)
                    .Item("writers").BeginList().Item().Value("stderr").EndList()
                .EndMap()
            .EndList()
        .EndMap();
    // clang-format on
    return ConvertTo<NLogging::TLogManagerConfigPtr>(node);
}

//! Whether the local file carries an executable bit; a job file delivered with one (the flow binary,
//! a python/java companion) must stay executable in the sandbox so the worker can run it.
bool IsLocalFileExecutable(const std::string& path)
{
    return (TFileStat(TString(path)).Mode & (S_IXUSR | S_IXGRP | S_IXOTH)) != 0;
}

//! The YSON-serialized YT_PROXY_URL_ALIASING_CONFIG to propagate into the job environment: the
//! explicitly configured rules if any, otherwise the launcher's own env (so a job that itself runs
//! under aliasing passes the same rules down to its child operation).
std::optional<std::string> BuildProxyUrlAliasingConfig(const THashMap<std::string, std::string>& rules)
{
    if (!rules.empty()) {
        auto yson = ConvertToYsonString(rules).ToString();
        return std::string(yson.data(), yson.size());
    }
    if (auto fromEnv = GetEnv("YT_PROXY_URL_ALIASING_CONFIG"); !fromEnv.empty()) {
        return std::string(fromEnv.data(), fromEnv.size());
    }
    return std::nullopt;
}

//! The forced binary checksum to propagate into the job environment. The launcher writes the
//! pipeline's flow core target from its own version, so jobs that resolved a different checksum
//! would never match that target: whoever forces the value must force the same one downstream.
std::optional<std::string> GetBinaryChecksumOverride()
{
    if (auto fromEnv = GetEnv("YT_FLOW_BINARY_CHECKSUM_OVERRIDE"); !fromEnv.empty()) {
        return std::string(fromEnv.data(), fromEnv.size());
    }
    return std::nullopt;
}

std::vector<std::string> ListLoadedObjectNames()
{
    std::vector<std::string> names;
#ifdef _linux_
    dl_iterate_phdr(
        [] (dl_phdr_info* info, size_t /*size*/, void* data) {
            static_cast<std::vector<std::string>*>(data)->emplace_back(info->dlpi_name ? info->dlpi_name : "");
            return 0;
        },
        &names);
#endif
    return names;
}

bool IsSystemLibraryPath(TStringBuf path)
{
    return std::any_of(SystemLibraryDirs.begin(), SystemLibraryDirs.end(), [&] (TStringBuf dir) {
        return path.StartsWith(dir);
    });
}

bool IsVdsoSoname(TStringBuf name)
{
    return std::find(VdsoSonames.begin(), VdsoSonames.end(), name) != VdsoSonames.end();
}

bool IsInSharedLibrariesDir(TStringBuf fileName)
{
    return fileName.Before('/') == SharedLibrariesDirName;
}

std::vector<NDetail::TJobSharedLibrary> CollectJobSharedLibraries()
{
    return NDetail::SelectJobSharedLibraries(ListLoadedObjectNames());
}

} // namespace

////////////////////////////////////////////////////////////////////////////////

namespace NDetail {

std::vector<TJobSharedLibrary> SelectJobSharedLibraries(const std::vector<std::string>& loadedObjectNames)
{
    std::vector<TJobSharedLibrary> libraries;
    THashMap<std::string, std::string> pathByFileName;
    for (const auto& path : loadedObjectNames) {
        if (path.empty() || IsVdsoSoname(path) || IsSystemLibraryPath(path)) {
            continue;
        }
        auto slash = path.rfind('/');
        auto fileName = slash == std::string::npos ? path : path.substr(slash + 1);
        THROW_ERROR_EXCEPTION_IF(fileName.empty() || fileName == "." || fileName == "..",
            "Loaded shared library path %Qv has no file name",
            path);
        auto [it, inserted] = pathByFileName.emplace(fileName, path);
        if (!inserted) {
            THROW_ERROR_EXCEPTION_IF(it->second != path,
                "Loaded shared libraries %Qv and %Qv share the file name %Qv",
                it->second,
                path,
                fileName);
            continue;
        }
        THROW_ERROR_EXCEPTION_UNLESS(TFileStat(TString(path)).IsFile(),
            "Loaded shared library %Qv is not a regular file",
            path);
        libraries.push_back({std::move(fileName), path});
    }
    return libraries;
}

TVanillaTaskSpec BuildVanillaTaskSpec(
    const std::string& name,
    const std::string& flowMode,
    const TFlowVanillaTask& task,
    const std::optional<std::string>& networkProject,
    const std::string& nodeConfigPath,
    const std::optional<std::string>& localBinaryPath,
    const std::vector<TJobSharedLibrary>& sharedLibraries,
    const TResolveJobFile& resolveFile)
{
    TVanillaTaskSpec taskSpec;
    taskSpec.Name = name;
    taskSpec.FlowMode = flowMode;
    taskSpec.JobCount = task.JobCount;
    taskSpec.MemoryLimit = task.MemoryLimit;
    taskSpec.CpuLimit = task.CpuLimit;
    taskSpec.SetContainerCpuLimit = task.SetContainerCpuLimit;
    taskSpec.EnableRpcProxyInJobProxy = task.EnableRpcProxyInJobProxy;
    taskSpec.PortCount = task.PortCount;
    taskSpec.Command = localBinaryPath
        ? Format("%v --config %v", *localBinaryPath, NodeConfigFileName)
        : Format("./%v --config %v", BinaryFileName, NodeConfigFileName);
    taskSpec.NetworkProject = networkProject;
    taskSpec.SystemLayerPath = task.SystemLayerPath;
    taskSpec.DockerImage = task.DockerImage;
    taskSpec.Environment = task.Environment;
    for (const auto* name : {"YTFLOW_CPU_LIMIT", "YTFLOW_CPU_TO_VCPU_FACTOR"}) {
        if (auto value = GetEnv(name); !value.empty()) {
            taskSpec.Environment.emplace(name, std::move(value));
        }
    }
    for (const auto& layer : task.Layers) {
        taskSpec.Layers.push_back(NYPath::TYPath(layer));
    }

    std::vector<std::pair<std::string, std::string>> uploads;
    if (!localBinaryPath) {
        uploads.push_back({std::string(BinaryFileName), GetExecPath()});
    }
    uploads.push_back({std::string(NodeConfigFileName), nodeConfigPath});
    for (const auto& [fileName, localPath] : task.LocalFiles) {
        uploads.emplace_back(fileName, localPath);
    }
    if (!localBinaryPath && !sharedLibraries.empty()) {
        for (const auto* files : {&task.LocalFiles, &task.CypressFiles}) {
            for (const auto& file : *files) {
                THROW_ERROR_EXCEPTION_IF(IsInSharedLibrariesDir(file.first),
                    "Job file %Qv collides with the shared libraries directory %Qv",
                    file.first,
                    SharedLibrariesDirName);
            }
        }
        for (const auto& library : sharedLibraries) {
            uploads.emplace_back(std::string(SharedLibrariesDirName) + "/" + library.FileName, library.LocalPath);
        }
        auto& librarySearchPath = taskSpec.Environment["LD_LIBRARY_PATH"];
        librarySearchPath = librarySearchPath.empty()
            ? std::string(SharedLibrariesSearchPath)
            : std::string(SharedLibrariesSearchPath) + ":" + librarySearchPath;
    }
    for (const auto& [fileName, localPath] : uploads) {
        bool executable = IsLocalFileExecutable(localPath);
        taskSpec.Files.push_back({fileName, resolveFile(fileName, localPath, executable), executable});
    }
    // External Cypress file references are passed through verbatim and never copied.
    for (const auto& [fileName, cypressPath] : task.CypressFiles) {
        taskSpec.Files.push_back({fileName, NYPath::TYPath(cypressPath), /*executable*/ false});
    }
    return taskSpec;
}

} // namespace NDetail

////////////////////////////////////////////////////////////////////////////////

void TVanillaTaskConfig::Register(TRegistrar registrar)
{
    // Required: count. Memory/cpu are optional; the launcher fills task-specific defaults.
    registrar.Parameter("count", &TThis::Count)
        .GreaterThan(0);
    registrar.Parameter("memory_limit", &TThis::MemoryLimit)
        .GreaterThan(NYTree::TSize(0))
        .Default();
    registrar.Parameter("cpu_limit", &TThis::CpuLimit)
        .GreaterThan(0)
        .Default();
    registrar.Parameter("set_container_cpu_limit", &TThis::SetContainerCpuLimit)
        .Default(false);
    registrar.Parameter("enable_rpc_proxy_in_job_proxy", &TThis::EnableRpcProxyInJobProxy)
        .Default(false);
    registrar.Parameter("port_count", &TThis::PortCount)
        .GreaterThanOrEqual(0)
        .Default();
    registrar.Parameter("local_files", &TThis::LocalFiles)
        .Default();
    registrar.Parameter("cypress_files", &TThis::CypressFiles)
        .Default();
    registrar.Parameter("layers", &TThis::Layers)
        .Default();
    registrar.Parameter("system_layer_path", &TThis::SystemLayerPath)
        .Default();
    registrar.Parameter("docker_image", &TThis::DockerImage)
        .Default();
}

////////////////////////////////////////////////////////////////////////////////

void TVanillaConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("enable", &TThis::Enable)
        .Default(false);

    // Required parameters — no default, fail YSON parsing if absent.
    registrar.Parameter("pool", &TThis::Pool)
        .NonEmpty();
    registrar.Parameter("worker", &TThis::Worker);

    registrar.Parameter("controller", &TThis::Controller)
        .DefaultCtor([] {
            auto config = New<TVanillaTaskConfig>();
            config->Count = 1;
            return config;
        });

    registrar.Parameter("runtime_cluster", &TThis::RuntimeCluster)
        .Default();
    registrar.Parameter("runtime_proxy_role", &TThis::RuntimeProxyRole)
        .Default();

    registrar.Parameter("cache_path", &TThis::CachePath)
        .NonEmpty()
        .Default(TString(VanillaFileCachePath));

    registrar.Parameter("max_failed_job_count", &TThis::MaxFailedJobCount)
        .Default(10000);
    registrar.Parameter("max_stderr_count", &TThis::MaxStderrCount)
        .Default(DefaultMaxStderrCount);
    registrar.Parameter("wait_timeout", &TThis::WaitTimeout)
        .Default(TDuration::Minutes(5));
    registrar.Parameter("solomon_resolver_tag", &TThis::SolomonResolverTag)
        .Default("ytflow_vanilla_common");

    registrar.Parameter("alias", &TThis::Alias)
        .Default();
    registrar.Parameter("title", &TThis::Title)
        .Default();
    registrar.Parameter("network_project", &TThis::NetworkProject)
        .Default(GetDefaultVanillaNetworkProject());

    registrar.Parameter("proxy_url_aliasing_rules", &TThis::ProxyUrlAliasingRules)
        .Default();

    registrar.Parameter("secret_env", &TThis::SecretEnv)
        .Default();

    registrar.Parameter("acl", &TThis::Acl)
        .Default();

    registrar.Parameter("node_config", &TThis::NodeConfigPatch)
        .Default();

    registrar.Postprocessor([] (TThis* config) {
        // Without a network project the jobs share the exec node's network, where the fixed
        // ports of co-located flow jobs collide — so default to YT-allocated ports there.
        // An explicit `port_count = 0` keeps the fixed ports.
        if (!config->NetworkProject) {
            if (!config->Controller->PortCount) {
                config->Controller->PortCount = GetPortCountThrough(EVanillaPort::NodeMonitoring);
            }
            if (!config->Worker->PortCount) {
                config->Worker->PortCount = GetPortCountThrough(EVanillaPort::CompanionMonitoring);
            }
        }
        // Both tasks persist local files under the same name in vanilla/files.
        for (const auto& [name, path] : config->Controller->LocalFiles) {
            auto it = config->Worker->LocalFiles.find(name);
            THROW_ERROR_EXCEPTION_IF(it != config->Worker->LocalFiles.end() && it->second != path,
                "Controller and worker specify different local files for %Qv",
                name);
        }
        if (config->Acl) {
            ValidateVanillaOperationAcl(*config->Acl);
        }
    });
}

////////////////////////////////////////////////////////////////////////////////

TFlowNodeConfigPtr BuildDefaultVanillaNodeConfig(
    const NYPath::TRichYPath& pipelinePath,
    std::optional<std::string> proxyRole,
    std::optional<int> portCount)
{
    // YT-allocated ports imply a shared-network host, where a fixed companion port may belong
    // to another job. Omit fixed companion ports there rather than risk cross-wiring.
    bool useFixedCompanionPorts = portCount.value_or(0) == 0;

    // clang-format off
    auto node = BuildYsonNodeFluently()
        .BeginMap()
            .Item("cluster_url").Value(pipelinePath.GetCluster().value())
            .Item("path").Value(pipelinePath.GetPath())
            .DoIf(proxyRole.has_value(), [&] (auto fluent) {
                fluent.Item("proxy_role").Value(*proxyRole);
            })
            .Item("rpc_port").Value(VanillaPorts[EVanillaPort::NodeRpc].DefaultPort)
            .Item("monitoring_port").Value(VanillaPorts[EVanillaPort::NodeMonitoring].DefaultPort)
            .DoIf(useFixedCompanionPorts, [&] (auto fluent) {
                fluent.Item("companion").Value(BuildFixedCompanionPorts());
            })
            .Item("abort_on_unrecognized_options").Value(false)
        .EndMap();
    // clang-format on
    auto config = ConvertTo<TFlowNodeConfigPtr>(node);
    config->SetSingletonConfig(BuildVanillaJobLoggingConfig());
    return config;
}

////////////////////////////////////////////////////////////////////////////////

TFlowNodeConfigPtr PatchVanillaNodeConfig(
    const TFlowNodeConfigPtr& nodeConfig,
    const INodePtr& patch)
{
    auto findMap = [] (const INodePtr& node, TStringBuf key) -> IMapNodePtr {
        if (!node || node->GetType() != ENodeType::Map) {
            return nullptr;
        }
        auto child = node->AsMap()->FindChild(TString(key));
        return child && child->GetType() == ENodeType::Map ? child->AsMap() : nullptr;
    };

    auto node = ConvertToNode(nodeConfig);

    // The patch is merged into a fully serialized config, and the backends spell their settings
    // under the same keys. Left in place, the Cypress five-second TTL would reach a chaos manager
    // that expects its own minute, so the subtree goes and the new backend fills it from its
    // own defaults.
    auto patchedElection = findMap(findMap(patch, "controller"), "election_manager");
    if (patchedElection && patchedElection->FindChild(TString(NController::ElectionBackendDiscriminator))) {
        if (auto controller = findMap(node, "controller")) {
            controller->RemoveChild(TString("election_manager"));
        }
    }

    return ConvertTo<TFlowNodeConfigPtr>(PatchNode(node, patch));
}

////////////////////////////////////////////////////////////////////////////////

namespace NDetail {

////////////////////////////////////////////////////////////////////////////////

void ApplyVanillaPortsFromEnvironment(TFlowNodeConfig* config)
{
    for (auto port : TEnumTraits<EVanillaPort>::GetDomainValues()) {
        auto name = Format("YT_PORT_%v", ToUnderlying(port));
        if (const char* value = std::getenv(name.c_str())) {
            VanillaPorts[port].SetPort(config, FromString<int>(value));
        }
    }
}

std::optional<int> GetVanillaControllerPortCount(
    std::optional<int> portCount,
    const TPipelineSpecPtr& pipelineSpec)
{
    constexpr int CompanionRpcPortCount = GetPortCountThrough(EVanillaPort::CompanionRpc);
    int requestedPortCount = portCount.value_or(0);
    if (requestedPortCount == 0 || requestedPortCount >= CompanionRpcPortCount) {
        return portCount;
    }

    for (const auto& resourceId : GetControllerResourceIds(pipelineSpec)) {
        const auto& className = GetOrCrash(pipelineSpec->Resources, resourceId)->ResourceClassName;
        if (className == "NYT::NFlow::NCompanion::TCompanionManager" ||
            className == "NYT::NFlow::NCompanion::TJavaCompanionManager")
        {
            return CompanionRpcPortCount;
        }
    }
    return portCount;
}

TVanillaNodeConfigs BuildVanillaNodeConfigs(
    const NYPath::TRichYPath& pipelinePath,
    const std::optional<std::string>& proxyRole,
    const TVanillaConfigPtr& vanillaConfig)
{
    int controllerPortCount = vanillaConfig->Controller->PortCount.value_or(0);
    int workerPortCount = vanillaConfig->Worker->PortCount.value_or(0);
    // Shared defaults must be safe for both tasks. A task using YT ports must not
    // inherit fixed companion ports for slots it did not request.
    auto common = BuildDefaultVanillaNodeConfig(pipelinePath, proxyRole, std::max(controllerPortCount, workerPortCount));
    const auto& patch = vanillaConfig->NodeConfigPatch;
    TVanillaNodeConfigs configs{
        .Common = patch ? PatchVanillaNodeConfig(common, patch) : common,
        .FixedTaskOverride = std::nullopt,
    };

    if ((controllerPortCount == 0) == (workerPortCount == 0)) {
        return configs;
    }

    if (auto ports = BuildFixedCompanionPorts(configs.Common->Companion); !ports.empty()) {
        // clang-format off
        auto overrides = BuildYsonStringFluently(EYsonFormat::Text)
            .BeginMap()
                .Item("companion").Value(ports)
            .EndMap();
        // clang-format on
        configs.FixedTaskOverride = std::string(overrides.ToString());
    }
    return configs;
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NDetail

////////////////////////////////////////////////////////////////////////////////

TVanillaOperationHandle LaunchInVanillaJob(
    const NYPath::TRichYPath& pipelinePath,
    const std::optional<std::string>& proxyRole,
    const TVanillaConfigPtr& vanillaConfig,
    const NClient::NCache::IClientsCachePtr& clientsCache,
    TDirectControllerCommandsConfigPtr directControllerCommands)
{
    if (!vanillaConfig->Enable) {
        return {};
    }

    // The vault is only assembled right before the operation starts, i.e. after the binary has been
    // uploaded; checking the names up front makes a missing variable fail before any of that.
    ValidateSecretEnv(vanillaConfig->SecretEnv);

    auto nodeConfigs = NDetail::BuildVanillaNodeConfigs(pipelinePath, proxyRole, vanillaConfig);

    auto pipelineCluster = pipelinePath.GetCluster().value();
    auto runtimeCluster = vanillaConfig->RuntimeCluster.value_or(pipelineCluster);
    bool sameCluster = runtimeCluster == pipelineCluster;
    auto runtimeProxyRole = sameCluster ? proxyRole : vanillaConfig->RuntimeProxyRole;
    auto alias = vanillaConfig->Alias.value_or(BuildVanillaOperationAlias(pipelinePath));

    // The node config is delivered to the job as the "node_config" file.
    auto nodeConfigFile = std::make_shared<TTempFile>(MakeTempName(/*wrkDir*/ nullptr, "config"));
    {
        TFileOutput output(nodeConfigFile->Name());
        output << ConvertToYsonString(nodeConfigs.Common).ToString();
    }

    auto pipelineClient = GetClusterClient(clientsCache, pipelineCluster, proxyRole);
    auto runtimeClient = GetClusterClient(clientsCache, runtimeCluster, runtimeProxyRole);

    auto operationAcl = vanillaConfig->Acl;
    if (operationAcl) {
        ValidateVanillaOperationAcl(*operationAcl);
        YT_TLOG_INFO("Using explicit vanilla operation ACL")
            .With("EntryCount", operationAcl->Entries.size());
        PreflightVanillaOperationAcl(runtimeClient, runtimeCluster, *operationAcl);
    }

    auto filesDir = GetVanillaFilesDir(pipelinePath.GetPath());
    auto aliasingConfig = BuildProxyUrlAliasingConfig(vanillaConfig->ProxyUrlAliasingRules);
    auto binaryChecksumOverride = GetBinaryChecksumOverride();

    // The cache-backed files keyed by in-job name (binary + node config + user local files), so the
    // commit phase can stamp the durable vanilla/files copy from the shared cache. The md5 is
    // computed once per file here and reused for both the runtime and the pipeline cluster uploads.
    struct TCanonicalFile
    {
        std::string LocalPath;
        bool Executable = false;
        TString MD5;
    };

    THashMap<std::string, TCanonicalFile> canonicalFiles;
    auto sharedLibraries = CollectJobSharedLibraries();

    auto makeTask = [&] (const TVanillaTaskConfigPtr& config) {
        TFlowVanillaTask task;
        task.JobCount = config->Count;
        task.MemoryLimit = config->MemoryLimit.value_or(NYTree::TSize(DefaultMemoryLimit));
        task.CpuLimit = config->CpuLimit.value_or(DefaultCpuLimit);
        task.SetContainerCpuLimit = config->SetContainerCpuLimit;
        task.EnableRpcProxyInJobProxy = config->EnableRpcProxyInJobProxy;
        if (task.EnableRpcProxyInJobProxy) {
            task.Environment["YT_FLOW_JOB_PROXY_CLUSTER"] = runtimeCluster;
        }
        task.PortCount = config->PortCount.value_or(0);
        if (task.PortCount == 0 && nodeConfigs.FixedTaskOverride) {
            task.Environment["YT_FLOW_CONFIG"] = *nodeConfigs.FixedTaskOverride;
        }
        task.LocalFiles = config->LocalFiles;
        task.CypressFiles = config->CypressFiles;
        task.Layers = config->Layers;
        task.SystemLayerPath = config->SystemLayerPath;
        task.DockerImage = config->DockerImage;
        if (aliasingConfig) {
            task.Environment["YT_PROXY_URL_ALIASING_CONFIG"] = *aliasingConfig;
        }
        if (binaryChecksumOverride) {
            task.Environment["YT_FLOW_BINARY_CHECKSUM_OVERRIDE"] = *binaryChecksumOverride;
        }
        return task;
    };

    // For the launch variant (`persist` = false) the file_paths reference the runtime cluster's
    // cache (uploading the canon there if missing); for the persisted variant they reference the
    // durable vanilla/files copies.
    auto buildTask = [&] (
        const std::string& name,
        const std::string& flowMode,
        const TVanillaTaskConfigPtr& config,
        bool persist) {
        return NDetail::BuildVanillaTaskSpec(
            name,
            flowMode,
            makeTask(config),
            vanillaConfig->NetworkProject,
            nodeConfigFile->Name(),
            // The reanimate source must hold the durable binary, so the launcher always canonicalizes
            // it into vanilla/files rather than running an ephemeral on-disk copy.
            /*localBinaryPath*/ std::nullopt,
            sharedLibraries,
            [&, persist] (const std::string& fileName, const std::string& localPath, bool executable) {
                auto& canonical = canonicalFiles[fileName];
                if (canonical.MD5.empty()) {
                    canonical = {localPath, executable, ComputeLocalFileMD5(localPath)};
                }
                return persist
                    ? NYPath::TYPath(Format("%v/%v", filesDir, fileName))
                    : EnsureFileInCache(runtimeClient, localPath, canonical.MD5, vanillaConfig->CachePath);
            });
    };

    auto buildOperationSpec = [&, operationAcl] (std::vector<TVanillaTaskSpec> tasks) {
        TVanillaSpec spec;
        spec.Pool = vanillaConfig->Pool;
        spec.Alias = alias;
        spec.Title = vanillaConfig->Title;
        spec.MaxFailedJobCount = static_cast<int>(vanillaConfig->MaxFailedJobCount);
        spec.MaxStderrCount = vanillaConfig->MaxStderrCount;
        spec.SolomonResolverTag = vanillaConfig->SolomonResolverTag;
        spec.MonitoringPort = nodeConfigs.Common->MonitoringPort;
        // Layers require porto nodes.
        spec.UsePorto = !vanillaConfig->Controller->Layers.empty() || !vanillaConfig->Worker->Layers.empty();
        spec.SecretEnv = vanillaConfig->SecretEnv;
        spec.Tasks = std::move(tasks);
        spec.Acl = operationAcl;
        return WithFlowPipelineUiLink(BuildVanillaOperationSpec(spec), pipelineCluster, pipelinePath.GetPath());
    };

    // Prepare: upload the canon into the runtime cluster's cache while a prior operation, if any,
    // keeps the pipeline running. The spec carries only the secret_env names; the secure vault is
    // injected from the environment right before the start (the same path reanimate takes).
    std::vector<TVanillaTaskSpec> runtimeTasks = {
        buildTask("controller", "Controller", vanillaConfig->Controller, /*persist*/ false),
        buildTask("worker", "Worker", vanillaConfig->Worker, /*persist*/ false),
    };
    auto launchSpec = buildOperationSpec(std::move(runtimeTasks));
    InjectSecureVaultFromEnv(launchSpec);

    // Switch (make-before-break): stop the prior operation, record the manifest, then start the
    // prepared one. The manifest goes first — the alias is known up front, and a write after the
    // start could fail, leaving a running operation the manifest does not point at.
    ShutdownPriorVanillaOperation(
        TFlowExecuteTarget(pipelineClient, std::move(directControllerCommands)),
        pipelinePath.GetPath(),
        vanillaConfig->WaitTimeout,
        clientsCache);

    auto manifest = New<TVanillaOperationManifest>();
    manifest->Cluster = runtimeCluster;
    manifest->Alias = alias;
    manifest->ProxyRole = runtimeProxyRole;
    WriteVanillaOperationManifest(pipelineClient, pipelinePath.GetPath(), manifest);

    auto operationId = WaitFor(runtimeClient->StartOperation(
        NScheduler::EOperationType::Vanilla,
        ConvertToYsonString(launchSpec)))
        .ValueOrThrow();
    YT_TLOG_INFO("Started vanilla operation")
        .With("Alias", alias)
        .With("Cluster", runtimeCluster)
        .With("OperationId", operationId);

    // Commit: only now refresh the durable canon, persist the spec, and prune stale files. A failure
    // before this point leaves the pipeline reanimatable on the previous version, since the old
    // vanilla/files and spec are untouched.
    NApi::TCreateNodeOptions dirOptions;
    dirOptions.Recursive = true;
    dirOptions.IgnoreExisting = true;
    WaitFor(pipelineClient->CreateNode(filesDir, NObjectClient::EObjectType::MapNode, dirOptions)).ThrowOnError();

    THashSet<std::string> keepNames;
    for (const auto& [fileName, file] : canonicalFiles) {
        auto pipelineCachePath = EnsureFileInCache(pipelineClient, file.LocalPath, file.MD5, vanillaConfig->CachePath);
        NApi::TCopyNodeOptions copyOptions;
        copyOptions.Recursive = true;
        copyOptions.Force = true;
        WaitFor(pipelineClient->CopyNode(pipelineCachePath, Format("%v/%v", filesDir, fileName), copyOptions))
            .ThrowOnError();
        // A nested in-job name (e.g. "java_companion/companion.jar") lives under a top-level child of
        // vanilla/files; keep that child, since the prune lists only the directory's direct children.
        keepNames.insert(fileName.substr(0, fileName.find('/')));
    }

    std::vector<TVanillaTaskSpec> persistTasks = {
        buildTask("controller", "Controller", vanillaConfig->Controller, /*persist*/ true),
        buildTask("worker", "Worker", vanillaConfig->Worker, /*persist*/ true),
    };
    auto persistSpec = buildOperationSpec(std::move(persistTasks));
    WriteVanillaOperationSpec(pipelineClient, pipelinePath.GetPath(), persistSpec);

    PruneVanillaFiles(pipelineClient, filesDir, keepNames);

    return TVanillaOperationHandle{
        .Client = runtimeClient,
        .OperationId = operationId,
    };
}

////////////////////////////////////////////////////////////////////////////////

IMapNodePtr NDetail::BuildFlowVanillaOperationSpec(const TFlowVanillaOptions& options, std::vector<TVanillaTaskSpec> tasks)
{
    const auto& nodeConfig = options.NodeConfig;
    TVanillaSpec spec;
    spec.Pool = options.Pool;
    NYPath::TRichYPath pipelinePath(nodeConfig->Path);
    pipelinePath.SetCluster(nodeConfig->ClusterUrl);
    spec.Alias = options.Alias.value_or(BuildVanillaOperationAlias(pipelinePath));
    spec.Title = options.Title;
    spec.MaxFailedJobCount = options.MaxFailedJobCount;
    spec.MaxStderrCount = options.MaxStderrCount;
    spec.SolomonResolverTag = options.SolomonResolverTag;
    spec.MonitoringPort = nodeConfig->MonitoringPort;
    spec.Description = options.Description;
    spec.UsePorto = !options.Controller.Layers.empty() || !options.Worker.Layers.empty();
    spec.Tasks = std::move(tasks);
    return WithFlowPipelineUiLink(BuildVanillaOperationSpec(spec), nodeConfig->ClusterUrl, nodeConfig->Path);
}

std::string StartFlowVanillaOperation(const TFlowVanillaOptions& options)
{
    const auto& nodeConfig = options.NodeConfig;
    // Both the cluster and the proxy role default to the node config's connection settings.
    auto runtimeCluster = options.RuntimeCluster.value_or(nodeConfig->ClusterUrl);
    auto proxyRole = options.ProxyRole ? options.ProxyRole : nodeConfig->ProxyRole;
    auto client = NClient::NCache::CreateClient(runtimeCluster, proxyRole);
    auto cacheDir = options.CachePath.empty() ? NYPath::TYPath(VanillaFileCachePath) : options.CachePath;
    auto aliasingConfig = BuildProxyUrlAliasingConfig(options.ProxyUrlAliasingRules);
    auto binaryChecksumOverride = GetBinaryChecksumOverride();

    // On a local (test) cluster the exec node shares this host's filesystem, so each job runs the
    // launcher binary straight from its on-disk path instead of receiving an uploaded multi-GB copy.
    // Uploading it (cache plus one delivered copy per controller/worker job) is what exhausts the
    // small node disks under the heavy agent suite. Mirrors the mapreduce client's local-mode binary
    // handling; this external entry point never persists, so no reanimate source is needed.
    std::optional<std::string> localBinaryPath;
    if (IsLocalModeCluster(client)) {
        localBinaryPath = GetExecPath();
    }
    auto sharedLibraries = localBinaryPath
        ? std::vector<NDetail::TJobSharedLibrary>()
        : CollectJobSharedLibraries();

    // The node config is delivered to the job as the "node_config" file.
    auto nodeConfigFile = std::make_shared<TTempFile>(MakeTempName(/*wrkDir*/ nullptr, "config"));
    {
        TFileOutput output(nodeConfigFile->Name());
        output << ConvertToYsonString(nodeConfig).ToString();
    }

    // Each local file is resolved to a Cypress path once and reused by the controller and worker tasks
    // (they share the binary), uploaded through the content-addressed cache so the md5 is computed once
    // and the blob deduplicated across operations. On a local cluster the binary, the one heavy file, is
    // not uploaded at all (it runs in place), so the cache only ever handles the small node config here.
    THashMap<std::string, NYPath::TYPath> resolvedFiles;
    auto resolveFile = [&] (const std::string& localPath) {
        auto [it, inserted] = resolvedFiles.try_emplace(localPath);
        if (inserted) {
            it->second = EnsureFileInCache(client, localPath, ComputeLocalFileMD5(localPath), cacheDir);
        }
        return it->second;
    };
    auto buildTask = [&] (const std::string& name, const std::string& flowMode, TFlowVanillaTask task) {
        if (task.EnableRpcProxyInJobProxy) {
            task.Environment["YT_FLOW_JOB_PROXY_CLUSTER"] = runtimeCluster;
        }
        if (aliasingConfig) {
            task.Environment.emplace("YT_PROXY_URL_ALIASING_CONFIG", *aliasingConfig);
        }
        if (binaryChecksumOverride) {
            task.Environment.emplace("YT_FLOW_BINARY_CHECKSUM_OVERRIDE", *binaryChecksumOverride);
        }
        return NDetail::BuildVanillaTaskSpec(
            name,
            flowMode,
            task,
            options.NetworkProject,
            nodeConfigFile->Name(),
            localBinaryPath,
            sharedLibraries,
            [&] (const std::string& /*fileName*/, const std::string& localPath, bool /*executable*/) {
                return resolveFile(localPath);
            });
    };

    auto specNode = NDetail::BuildFlowVanillaOperationSpec(
        options,
        {
            buildTask("controller", "Controller", options.Controller),
            buildTask("worker", "Worker", options.Worker),
        });
    // External launchers deliver a literal secure vault rather than secret_env names.
    specNode->RemoveChild("secret_env");
    auto secureVault = GetEphemeralNodeFactory()->CreateMap();
    for (const auto& [name, value] : options.SecureVault) {
        secureVault->AddChild(name, ConvertToNode(value));
    }
    if (!secureVault->FindChild("YT_TOKEN")) {
        secureVault->AddChild("YT_TOKEN", ConvertToNode(NAuth::LoadToken().value()));
    }
    specNode->AddChild("secure_vault", secureVault);

    NApi::TStartOperationOptions startOptions;
    startOptions.TransactionId = options.TransactionId;
    auto operationId = WaitFor(client->StartOperation(
        NScheduler::EOperationType::Vanilla,
        ConvertToYsonString(specNode),
        startOptions))
        .ValueOrThrow();
    return Format("%v", operationId);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow
