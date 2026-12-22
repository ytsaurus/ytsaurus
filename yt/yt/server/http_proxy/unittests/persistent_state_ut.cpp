#include <yt/yt/core/test_framework/framework.h>

#include <yt/yt/server/http_proxy/dynamic_config_manager.h>
#include <yt/yt/server/http_proxy/persistent_state.h>

#include <yt/yt/library/tracing/jaeger/config.h>

#include <yt/yt/core/concurrency/action_queue.h>
#include <yt/yt/core/concurrency/scheduler.h>

#include <yt/yt/core/misc/fs.h>

#include <yt/yt/core/ytree/convert.h>
#include <yt/yt/core/ytree/helpers.h>

#include <util/folder/tempdir.h>

namespace NYT::NHttpProxy {
namespace {

using namespace NConcurrency;
using namespace NYTree;
using namespace NYson;

////////////////////////////////////////////////////////////////////////////////

TProxyPersistentStatePtr CreatePersistentState()
{
    auto state = New<TProxyPersistentState>();
    state->ProxyDirectory = ConvertTo<IMapNodePtr>(TYsonStringBuf("{http={proxy={}};rpc={};grpc={}}"));
    state->ProxyDirectoryVersion = 0;
    state->DynamicConfig = ConvertTo<IMapNodePtr>(TYsonStringBuf("{}"));
    state->ClusterConnection = ConvertTo<IMapNodePtr>(TYsonStringBuf(
        "{primary_master={cell_id=\"1-1-a0259-1\";addresses=[\"localhost:9010\"]}}"));
    state->Validate();

    return state;
}

TEST(TPersistentStateManagerTest, RejectsOlderProxyDirectoryRevisions)
{
    TTempDir directory;
    auto storageConfig = New<NServer::TVersionedBlobStorageConfig>();
    NServer::TVersionedBlobStorage storage(directory.Name(), storageConfig);
    auto initialState = CreatePersistentState();
    storage.Save(TProxyPersistentState::YsonSchemaVersion, ConvertToYsonString(initialState, EYsonFormat::Binary).ToString());

    auto queue = New<TActionQueue>("Test");
    auto manager = New<TPersistentStateManager>(
        directory.Name(),
        storageConfig,
        /*client*/ nullptr,
        queue->GetInvoker());

    auto future = BIND([&] {
        auto state = manager->Load();
        ASSERT_TRUE(state);
        EXPECT_EQ(0u, state->ProxyDirectoryVersion);

        manager->UpdateClusterState(
            {.ProxyDirectory = initialState->ProxyDirectory, .ProxyDirectoryVersion = 10},
            /*clusterConnection*/ nullptr);
        EXPECT_EQ(10u, state->ProxyDirectoryVersion);

        auto otherDirectory = ConvertTo<IMapNodePtr>(TYsonStringBuf("{http={other_proxy={}};rpc={};grpc={}}"));
        manager->UpdateClusterState(
            {.ProxyDirectory = otherDirectory, .ProxyDirectoryVersion = 9},
            /*clusterConnection*/ nullptr);
        EXPECT_EQ(10u, state->ProxyDirectoryVersion);
        EXPECT_TRUE(AreNodesEqual(initialState->ProxyDirectory, state->ProxyDirectory));

        auto latest = storage.LoadLatest();
        ASSERT_TRUE(latest);
        EXPECT_EQ(1u, latest->Generation);

        auto otherConnection = ConvertTo<IMapNodePtr>(TYsonStringBuf(
            "{primary_master={cell_id=\"1-1-a0259-1\";addresses=[\"localhost:9011\"]}}"));
        manager->UpdateClusterState(
            {.ProxyDirectory = otherDirectory, .ProxyDirectoryVersion = 11},
            otherConnection);
        latest = storage.LoadLatest();
        ASSERT_TRUE(latest);
        EXPECT_EQ(2u, latest->Generation);
        auto savedState = ConvertTo<TProxyPersistentStatePtr>(TYsonStringBuf(latest->Data));
        EXPECT_EQ(11u, savedState->ProxyDirectoryVersion);
        EXPECT_TRUE(AreNodesEqual(otherDirectory, savedState->ProxyDirectory));
        EXPECT_TRUE(AreNodesEqual(otherConnection, savedState->ClusterConnection));

        manager->UpdateClusterState(
            {.ProxyDirectory = initialState->ProxyDirectory, .ProxyDirectoryVersion = 10},
            initialState->ClusterConnection);
        EXPECT_EQ(11u, state->ProxyDirectoryVersion);
        EXPECT_TRUE(AreNodesEqual(otherDirectory, state->ProxyDirectory));
        EXPECT_TRUE(AreNodesEqual(initialState->ClusterConnection, state->ClusterConnection));
    })
        .AsyncVia(queue->GetInvoker())
        .Run();

    WaitFor(future)
        .ThrowOnError();
}

TEST(TPersistentStateManagerTest, RetriesFailedSaveWithUnchangedState)
{
    TTempDir directory;
    auto path = NFS::CombinePaths(directory.Name(), "state");
    auto storageConfig = New<NServer::TVersionedBlobStorageConfig>();
    NServer::TVersionedBlobStorage storage(path, storageConfig);
    auto state = CreatePersistentState();
    auto queue = New<TActionQueue>("Test");
    auto manager = New<TPersistentStateManager>(
        path,
        storageConfig,
        /*client*/ nullptr,
        queue->GetInvoker());

    auto future = BIND([&] {
        manager->UpdateDynamicConfig(state->DynamicConfig);
        manager->UpdateClusterState(
            {.ProxyDirectory = state->ProxyDirectory, .ProxyDirectoryVersion = state->ProxyDirectoryVersion},
            state->ClusterConnection);
        EXPECT_FALSE(storage.LoadLatest());

        NFS::MakeDirRecursive(path);
        manager->UpdateClusterState(/*meta*/ {}, state->ClusterConnection);
        auto latest = storage.LoadLatest();
        ASSERT_TRUE(latest);
        auto savedState = ConvertTo<TProxyPersistentStatePtr>(TYsonStringBuf(latest->Data));
        EXPECT_TRUE(AreNodesEqual(state->ProxyDirectory, savedState->ProxyDirectory));

        manager->UpdateDynamicConfig(state->DynamicConfig);
        manager->UpdateClusterState(
            {.ProxyDirectory = state->ProxyDirectory, .ProxyDirectoryVersion = state->ProxyDirectoryVersion},
            state->ClusterConnection);
        latest = storage.LoadLatest();
        ASSERT_TRUE(latest);
        EXPECT_EQ(1u, latest->Generation);
    })
        .AsyncVia(queue->GetInvoker())
        .Run();

    WaitFor(future)
        .ThrowOnError();
}

TEST(TPersistentStateManagerTest, ReportsSnapshotConfigApplicationFailure)
{
    auto queue = New<TActionQueue>("Test");
    auto manager = New<NDynamicConfig::TDynamicConfigManagerBase<TProxyDynamicConfig>>(
        NDynamicConfig::TDynamicConfigManagerOptions{
            .Name = "Test",
        },
        New<NDynamicConfig::TDynamicConfigManagerConfig>(),
        /*client*/ nullptr,
        queue->GetInvoker());
    bool rejectConfig = true;
    manager->SubscribeBeforeConfigChanged(BIND([&] (const TProxyDynamicConfigPtr&, const TProxyDynamicConfigPtr&) {
        if (rejectConfig) {
            THROW_ERROR_EXCEPTION("Cannot apply test config");
        }
    }));

    auto future = BIND([&] {
        auto config = ConvertTo<IMapNodePtr>(TYsonStringBuf("{tracing={user_sample_rate={snapshot_test=1.0}}}"));
        EXPECT_FALSE(manager->LoadConfigFromSnapshot(config));
        EXPECT_FALSE(manager->IsConfigLoaded());

        rejectConfig = false;
        EXPECT_TRUE(manager->LoadConfigFromSnapshot(config));
        EXPECT_TRUE(manager->IsConfigLoaded());
        const auto& rates = manager->GetConfig()->Tracing->UserSampleRate;
        auto rateIt = rates.find("snapshot_test");
        ASSERT_NE(rates.end(), rateIt);
        EXPECT_DOUBLE_EQ(1.0, rateIt->second);
    })
        .AsyncVia(queue->GetInvoker())
        .Run();

    WaitFor(future)
        .ThrowOnError();
}

////////////////////////////////////////////////////////////////////////////////

} // namespace
} // namespace NYT::NHttpProxy
