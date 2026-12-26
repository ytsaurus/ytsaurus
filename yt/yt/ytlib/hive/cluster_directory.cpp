#include "cluster_directory.h"

#include "config.h"
#include "private.h"

#include <yt/yt_proto/yt/client/hive/proto/cluster_directory.pb.h>

#include <yt/yt/ytlib/api/native/client.h>
#include <yt/yt/ytlib/api/native/config.h>
#include <yt/yt/ytlib/api/native/connection.h>

#include <yt/yt/client/object_client/helpers.h>

#include <yt/yt/core/actions/bind.h>

#include <yt/yt/core/concurrency/serialized_invoker.h>

#include <yt/yt/core/misc/collection_helpers.h>

#include <yt/yt/core/rpc/dispatcher.h>

#include <yt/yt/core/ytree/composite_map.h>
#include <yt/yt/core/ytree/convert.h>
#include <yt/yt/core/ytree/fluent.h>
#include <yt/yt/core/ytree/virtual.h>
#include <yt/yt/core/ytree/ypath_client.h>
#include <yt/yt/core/ytree/ypath_service.h>

#include <yt/yt/library/re2/re2.h>

namespace NYT::NHiveClient {

using namespace NRpc;
using namespace NApi;
using namespace NObjectClient;
using namespace NYTree;
using namespace NConcurrency;
using namespace NYson;

////////////////////////////////////////////////////////////////////////////////

constinit const auto Logger = HiveClientLogger;

////////////////////////////////////////////////////////////////////////////////

namespace {

void ValidateDynamicConfigPatch(const IMapNodePtr& dynamicConfigPatch)
{
    // The cluster directory's TVM id index is only updated when
    // connections are registered or unregistered, so changing the id via
    // reconfiguration would leave authentication state inconsistent.
    if (dynamicConfigPatch && dynamicConfigPatch->FindChild("tvm_id")) {
        THROW_ERROR_EXCEPTION(
            "Remote cluster dynamic configuration patch cannot override TVM ID");
    }
}

IMapNodePtr BuildDynamicConfigPatch(
    const std::string& clusterName,
    const std::vector<TRemoteClusterConnectionPatchRulePtr>& dynamicConfigPatchRules)
{
    IMapNodePtr dynamicConfigPatch;
    for (const auto& rule : dynamicConfigPatchRules) {
        if (!NRe2::TRe2::FullMatch(re2::StringPiece(clusterName), *rule->ClusterRegex)) {
            continue;
        }

        dynamicConfigPatch = dynamicConfigPatch
            ? PatchNode(dynamicConfigPatch, rule->Patch)->AsMap()
            : CloneNode(rule->Patch)->AsMap();
    }
    return dynamicConfigPatch;
}

NNative::TConnectionDynamicConfigPtr BuildEffectiveDynamicConfig(
    const NNative::TConnectionDynamicConfigPtr& clusterDirectoryConfig,
    const IMapNodePtr& dynamicConfigPatch)
{
    if (!dynamicConfigPatch) {
        return clusterDirectoryConfig;
    }

    auto effectiveConfigNode = PatchNode(ConvertToNode(clusterDirectoryConfig), dynamicConfigPatch);
    auto effectiveConfig = New<NNative::TConnectionDynamicConfig>();
    effectiveConfig->SetUnrecognizedStrategy(EUnrecognizedStrategy::KeepRecursive);
    Deserialize(*effectiveConfig, effectiveConfigNode);
    return effectiveConfig;
}

} // namespace

////////////////////////////////////////////////////////////////////////////////

TClusterDirectory::TClusterDirectory(NNative::TConnectionOptions connectionOptions)
    : TBase(std::move(connectionOptions))
    , ReconfigureInvoker_(CreateSerializedInvoker(TDispatcher::Get()->GetHeavyInvoker()))
{ }

////////////////////////////////////////////////////////////////////////////////

class TClusterDirectory::TClustersOrchid
    : public TVirtualMapBase
{
public:
    explicit TClustersOrchid(TClusterDirectoryPtr clusterDirectory)
        : ClusterDirectory_(std::move(clusterDirectory))
    { }

private:
    const TClusterDirectoryPtr ClusterDirectory_;

    std::vector<std::string> GetKeys(i64 limit) const override
    {
        auto keys = ClusterDirectory_->GetClusterNames();
        if (std::ssize(keys) > limit) {
            keys.resize(limit);
        }
        return keys;
    }

    i64 GetSize() const override
    {
        return std::ssize(ClusterDirectory_->GetClusterNames());
    }

    IYPathServicePtr FindItemService(const std::string& key) const override
    {
        auto cluster = ClusterDirectory_->FindCluster(key);
        if (!cluster) {
            return nullptr;
        }

        auto dynamicConfigPatch = ClusterDirectory_->FindDynamicConfigPatch(key);
        if (!dynamicConfigPatch) {
            dynamicConfigPatch = BuildYsonNodeFluently()
                .BeginMap()
                .EndMap()
                ->AsMap();
        }

        return IYPathService::FromProducer(BIND([
            cluster = std::move(*cluster),
            dynamicConfigPatch = std::move(dynamicConfigPatch)
        ] (IYsonConsumer* consumer) {
            BuildYsonFluently(consumer)
                .BeginMap()
                    .Item("static_config").Value(cluster.Connection->GetStaticConfig())
                    .Item("dynamic_config").Value(cluster.Connection->GetConfig())
                    .Item("config_layers")
                        .BeginMap()
                            .Item("cluster_directory").Value(cluster.ConnectionConfig)
                            .Item("dynamic_config_patch").Value(dynamicConfigPatch)
                        .EndMap()
                .EndMap();
        }));
    }
};

IYPathServicePtr TClusterDirectory::GetOrchidService()
{
    auto dynamicConfigPatches = IYPathService::FromProducer(BIND([
        this, this_ = MakeStrong(this)
    ] (IYsonConsumer* consumer) {
        auto states = GetDynamicConfigPatchStates();
        BuildYsonFluently(consumer)
            .DoMapFor(states, [] (TFluentMap fluent, const auto& pair) {
                const auto& [clusterName, state] = pair;
                auto unrecognizedOptions = state.EffectiveConfig
                    ? state.EffectiveConfig->GetRecursiveUnrecognized()
                    : nullptr;
                fluent.Item(clusterName)
                    .BeginMap()
                        .Item("patch").Value(state.Patch)
                        .Item("applied").Value(state.Error.IsOK())
                        .DoIf(!state.Error.IsOK(), [&] (TFluentMap fluent) {
                            fluent.Item("error").Value(state.Error);
                        })
                        .DoIf(unrecognizedOptions && unrecognizedOptions->GetChildCount() > 0, [&] (TFluentMap fluent) {
                            fluent.Item("unrecognized_options").Value(unrecognizedOptions);
                        })
                    .EndMap();
            });
    }));

    return CreateCompositeMapService()
        ->AddChild("clusters", New<TClustersOrchid>(MakeStrong(this)))
        ->AddChild("dynamic_config_patches", std::move(dynamicConfigPatches));
}

NNative::IConnectionPtr TClusterDirectory::CreateConnection(
    const std::string& name,
    const INodePtr& config)
{
    YT_ASSERT_SPINLOCK_AFFINITY(Lock_);

    auto typedConfig = ConvertTo<NNative::TConnectionCompoundConfigPtr>(config);
    if (!typedConfig->Static->ClusterName) {
        typedConfig->Static->ClusterName = name;
    }

    TDynamicConfigPatchState state;
    NNative::IConnectionPtr connection;

    try {
        state.Patch = BuildDynamicConfigPatch(name, DynamicConfigPatchRules_);
        if (state.Patch) {
            auto effectiveConfig = BuildEffectiveDynamicConfig(typedConfig->Dynamic, state.Patch);
            connection = NNative::CreateConnection(
                typedConfig->Static,
                effectiveConfig,
                ConnectionOptions_,
                MakeStrong(this));
            state.EffectiveConfig = std::move(effectiveConfig);
        }
    } catch (const std::exception& ex) {
        state.Error = TError("Failed to apply dynamic configuration patch while creating connection to remote cluster %Qv", name)
            .With(ex);
        YT_TLOG_ERROR("Failed to create remote cluster connection with dynamic configuration patch")
            .With("Name", name)
            .With(ex);
    }

    if (!connection) {
        connection = NNative::CreateConnection(
            typedConfig->Static,
            typedConfig->Dynamic,
            ConnectionOptions_,
            MakeStrong(this));
    }

    GuardedSetDynamicConfigPatchState(name, std::move(state));

    return connection;
}

void TClusterDirectory::Clear()
{
    auto guard = Guard(Lock_);
    GuardedClear();
    DynamicConfigPatchStates_.clear();
}

void TClusterDirectory::Reconfigure(
    const std::vector<TRemoteClusterConnectionPatchRulePtr>& dynamicConfigPatchRules)
{
    for (const auto& rule : dynamicConfigPatchRules) {
        if (!rule) {
            THROW_ERROR_EXCEPTION(
                "Remote cluster dynamic configuration rule must not be null");
        }

        try {
            ValidateDynamicConfigPatch(rule->Patch);
        } catch (const std::exception& ex) {
            THROW_ERROR_EXCEPTION(
                "Invalid dynamic configuration patch for remote clusters matching %Qv",
                rule->ClusterRegex->pattern())
                .With(ex);
        }
    }

    auto guard = Guard(Lock_);
    DynamicConfigPatchRules_ = dynamicConfigPatchRules;
    BIND(
        &TClusterDirectory::ReconfigureConnections,
        MakeWeak(this),
        GuardedGetClusters(),
        dynamicConfigPatchRules)
        .Via(ReconfigureInvoker_)
        .Run();
}

void TClusterDirectory::GuardedClearClusterState(const std::string& name)
{
    YT_ASSERT_SPINLOCK_AFFINITY(Lock_);
    DynamicConfigPatchStates_.erase(name);
}

void TClusterDirectory::ReconfigureConnections(
    const std::vector<TCluster>& clusters,
    const std::vector<TRemoteClusterConnectionPatchRulePtr>& rules)
{
    TForbidContextSwitchGuard contextSwitchGuard;

    for (const auto& cluster : clusters) {
        auto isClusterUnchanged = [&] {
            auto currentCluster = GuardedFindCluster(cluster.Name);
            return currentCluster && currentCluster->Connection == cluster.Connection;
        };

        TDynamicConfigPatchState previousState;

        {
            auto guard = Guard(Lock_);

            if (!isClusterUnchanged()) {
                continue;
            }

            previousState = GetOrDefault(DynamicConfigPatchStates_, cluster.Name);
        }

        TDynamicConfigPatchState newState;
        try {
            newState.Patch = BuildDynamicConfigPatch(cluster.Name, rules);
            if (previousState.Error.IsOK() && AreNodesEqual(previousState.Patch, newState.Patch)) {
                continue;
            }

            auto config = ConvertTo<NNative::TConnectionCompoundConfigPtr>(cluster.ConnectionConfig);
            auto effectiveConfig = BuildEffectiveDynamicConfig(config->Dynamic, newState.Patch);
            cluster.Connection->Reconfigure(effectiveConfig);
            newState.EffectiveConfig = std::move(effectiveConfig);

            YT_TLOG_DEBUG("Remote cluster connection reconfigured")
                .With("Name", cluster.Name);
        } catch (const std::exception& ex) {
            newState.Error = TError("Failed to reconfigure connection to remote cluster %Qv", cluster.Name)
                .With(ex);

            YT_TLOG_ERROR("Failed to reconfigure remote cluster connection")
                .With("Name", cluster.Name)
                .With(ex);
        }

        {
            auto guard = Guard(Lock_);

            if (isClusterUnchanged()) {
                GuardedSetDynamicConfigPatchState(cluster.Name, std::move(newState));
            }
        }
    }
}

void TClusterDirectory::GuardedSetDynamicConfigPatchState(const std::string& name, TDynamicConfigPatchState state)
{
    YT_ASSERT_SPINLOCK_AFFINITY(Lock_);

    if (state.Patch || !state.Error.IsOK()) {
        DynamicConfigPatchStates_[name] = std::move(state);
    } else {
        DynamicConfigPatchStates_.erase(name);
    }
}

IMapNodePtr TClusterDirectory::FindDynamicConfigPatch(const std::string& clusterName) const
{
    auto guard = Guard(Lock_);
    return GetOrDefault(DynamicConfigPatchStates_, clusterName).Patch;
}

THashMap<std::string, TClusterDirectory::TDynamicConfigPatchState> TClusterDirectory::GetDynamicConfigPatchStates() const
{
    auto guard = Guard(Lock_);
    return DynamicConfigPatchStates_;
}

TCellTagList TClusterDirectory::GetCellTags(const TClusterDirectory::TCluster& cluster)
{
    auto secondaryTags = cluster.Connection->GetSecondaryMasterCellTags();
    // NB(coteeq): Insert primary master to the beginning for the sanity of debug messages.
    secondaryTags.insert(secondaryTags.begin(), cluster.Connection->GetPrimaryMasterCellTag());
    return secondaryTags;
}

////////////////////////////////////////////////////////////////////////////////

TClientDirectory::TClientDirectory(
    TClusterDirectoryPtr clusterDirectory,
    TClientOptions clientOptions)
    : ClusterDirectory_(std::move(clusterDirectory))
    , ClientOptions_(std::move(clientOptions))
{ }

NNative::IClientPtr TClientDirectory::FindClient(const std::string& clusterName) const
{
    const auto& connection = ClusterDirectory_->FindConnection(clusterName);
    return NNative::CreateClient(connection, ClientOptions_);
}

NNative::IClientPtr TClientDirectory::GetClientOrThrow(const std::string& clusterName) const
{
    const auto& connection = ClusterDirectory_->GetConnectionOrThrow(clusterName);
    return NNative::CreateClient(connection, ClientOptions_);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NHiveClient
