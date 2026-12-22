#include "persistent_state.h"

#include "config.h"
#include "private.h"

#include <yt/yt/client/api/etc_client.h>

#include <yt/yt/ytlib/api/native/config.h>

#include <yt/yt/core/concurrency/periodic_executor.h>
#include <yt/yt/core/concurrency/scheduler.h>

#include <yt/yt/core/ytree/convert.h>
#include <yt/yt/core/ytree/helpers.h>

namespace NYT::NHttpProxy {

using namespace NApi;
using namespace NConcurrency;
using namespace NYTree;
using namespace NYson;

////////////////////////////////////////////////////////////////////////////////

constinit const auto Logger = HttpProxyLogger;

namespace {

TProxyPersistentStatePtr TryDecodeSnapshot(const NServer::TStoredBlob& candidate)
{
    if (candidate.FormatVersion != TProxyPersistentState::YsonSchemaVersion) {
        return nullptr;
    }

    try {
        auto state = ConvertTo<TProxyPersistentStatePtr>(TYsonStringBuf(candidate.Data));
        state->Validate();

        return state;
    } catch (const std::exception& ex) {
        YT_TLOG_WARNING("Failed to decode HTTP proxy persistent state")
            .With("Generation", candidate.Generation)
            .With(ex);
    }

    return nullptr;
}

} // namespace

////////////////////////////////////////////////////////////////////////////////

void TProxyPersistentState::Register(TRegistrar registrar)
{
    registrar.Parameter("proxy_directory", &TThis::ProxyDirectory)
        .Default();
    registrar.Parameter("proxy_directory_version", &TThis::ProxyDirectoryVersion);
    registrar.Parameter("dynamic_config", &TThis::DynamicConfig)
        .Default();
    registrar.Parameter("cluster_connection", &TThis::ClusterConnection)
        .Default();
}

void TProxyPersistentState::Validate() const
{
    if (!ProxyDirectory || !ProxyDirectory->FindChild("http") ||
        !ProxyDirectory->FindChild("rpc") || !ProxyDirectory->FindChild("grpc") ||
        !DynamicConfig || !ClusterConnection)
    {
        THROW_ERROR_EXCEPTION("Incomplete HTTP proxy persistent state");
    }

    ProxyDirectory->GetChildOrThrow("http")->AsMap();
    ProxyDirectory->GetChildOrThrow("rpc")->AsMap();
    ProxyDirectory->GetChildOrThrow("grpc")->AsMap();
    if (ProxyDirectory->GetChildOrThrow("http")->AsMap()->GetChildCount() == 0) {
        THROW_ERROR_EXCEPTION("HTTP proxy directory has no proxies");
    }
    auto config = New<TProxyDynamicConfig>();
    config->SetUnrecognizedStrategy(EUnrecognizedStrategy::KeepRecursive);
    config->Load(DynamicConfig);
    ConvertTo<NApi::NNative::TConnectionCompoundConfigPtr>(ClusterConnection);
}

TPersistentStateManager::TPersistentStateManager(
    std::string path,
    NServer::TVersionedBlobStorageConfigPtr storageConfig,
    IClientPtr client,
    IInvokerPtr controlInvoker)
    : Client_(std::move(client))
    , ControlInvoker_(std::move(controlInvoker))
    , Storage_(std::make_unique<NServer::TVersionedBlobStorage>(std::move(path), std::move(storageConfig)))
    , UpdateExecutor_(New<TPeriodicExecutor>(
        ControlInvoker_,
        BIND(&TPersistentStateManager::OnUpdate, MakeWeak(this)),
        TPeriodicExecutorOptions::WithJitter(TDuration::Seconds(15))))
    , LoadedGenerationGauge_(HttpProxyProfiler().Gauge("/persistent_state/loaded_generation"))
    , State_(New<TProxyPersistentState>())
{ }

TProxyPersistentStatePtr TPersistentStateManager::Load()
{
    YT_ASSERT_INVOKER_AFFINITY(ControlInvoker_);

    if (auto latest = Storage_->LoadLatest()) {
        return TryLoadSnapshot(*latest);
    }

    for (const auto& candidate : Storage_->LoadCandidates()) {
        if (auto state = TryLoadSnapshot(candidate)) {
            return state;
        }
    }

    return nullptr;
}

TProxyPersistentStatePtr TPersistentStateManager::TryLoadSnapshot(const NServer::TStoredBlob& candidate)
{
    auto state = TryDecodeSnapshot(candidate);
    if (!state) {
        return nullptr;
    }

    State_ = state;
    Dirty_ = false;
    LoadedGeneration_ = candidate.Generation;
    YT_TLOG_INFO("Loaded HTTP proxy persistent state")
        .With("Generation", LoadedGeneration_);

    return state;
}

void TPersistentStateManager::MarkSnapshotApplied()
{
    YT_ASSERT_INVOKER_AFFINITY(ControlInvoker_);

    LoadedGenerationGauge_.Update(LoadedGeneration_);
    YT_TLOG_INFO("Applied HTTP proxy persistent state")
        .With("Generation", LoadedGeneration_);
}

void TPersistentStateManager::Start()
{
    UpdateExecutor_->Start();
    UpdateExecutor_->ScheduleOutOfBand();
}

void TPersistentStateManager::UpdateDynamicConfig(IMapNodePtr config)
{
    YT_ASSERT_INVOKER_AFFINITY(ControlInvoker_);

    if (!AreNodesEqual(State_->DynamicConfig, config)) {
        State_->DynamicConfig = std::move(config);
        Dirty_ = true;
    }

    MaybeSave();
}

void TPersistentStateManager::UpdateClusterState(TClusterMeta meta, IMapNodePtr clusterConnection)
{
    YT_ASSERT_INVOKER_AFFINITY(ControlInvoker_);

    if (meta.ProxyDirectory &&
        (!State_->ProxyDirectory || meta.ProxyDirectoryVersion >= State_->ProxyDirectoryVersion))
    {
        State_->ProxyDirectoryVersion = meta.ProxyDirectoryVersion;
        if (!AreNodesEqual(State_->ProxyDirectory, meta.ProxyDirectory)) {
            State_->ProxyDirectory = std::move(meta.ProxyDirectory);
            Dirty_ = true;
        }
    }

    if (clusterConnection && !AreNodesEqual(State_->ClusterConnection, clusterConnection)) {
        State_->ClusterConnection = std::move(clusterConnection);
        Dirty_ = true;
    }

    MaybeSave();
}

void TPersistentStateManager::OnUpdate()
{
    YT_ASSERT_INVOKER_AFFINITY(ControlInvoker_);

    TGetClusterMetaOptions metaOptions;
    metaOptions.PopulateProxyDirectory = true;
    metaOptions.ReadFrom = EMasterChannelKind::Cache;
    auto metaFuture = Client_->GetClusterMeta(metaOptions);

    TGetNodeOptions connectionOptions;
    connectionOptions.ReadFrom = EMasterChannelKind::Cache;
    auto connectionFuture = Client_->GetNode("//sys/@cluster_connection", connectionOptions);

    TClusterMeta meta;
    try {
        meta = WaitFor(metaFuture)
            .ValueOrThrow();
    } catch (const std::exception& ex) {
        YT_TLOG_WARNING("Failed to update proxy directory from master")
            .With(ex);
    }

    IMapNodePtr clusterConnection;
    try {
        auto value = WaitFor(connectionFuture)
            .ValueOrThrow();
        clusterConnection = ConvertTo<IMapNodePtr>(value);
    } catch (const std::exception& ex) {
        YT_TLOG_WARNING("Failed to update cluster connection from master")
            .With(ex);
    }

    UpdateClusterState(std::move(meta), std::move(clusterConnection));
}

void TPersistentStateManager::MaybeSave()
{
    if (!Dirty_ || !State_->ProxyDirectory || !State_->DynamicConfig || !State_->ClusterConnection) {
        return;
    }

    try {
        State_->Validate();
        auto binaryYson = ConvertToYsonString(State_, EYsonFormat::Binary);
        Storage_->Save(TProxyPersistentState::YsonSchemaVersion, binaryYson.ToString());
        Dirty_ = false;
    } catch (const std::exception& ex) {
        YT_TLOG_WARNING("Failed to persist HTTP proxy state")
            .With(ex);
    }
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NHttpProxy
