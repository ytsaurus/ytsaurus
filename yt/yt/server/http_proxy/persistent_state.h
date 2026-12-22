#pragma once

#include "public.h"

#include <yt/yt/server/lib/misc/versioned_blob_storage.h>

#include <yt/yt/client/api/client.h>

#include <yt/yt/core/concurrency/public.h>

#include <yt/yt/core/ytree/yson_struct.h>

#include <yt/yt/library/profiling/sensor.h>

#include <memory>

namespace NYT::NHttpProxy {

////////////////////////////////////////////////////////////////////////////////

struct TProxyPersistentState
    : public NYTree::TYsonStruct
{
    // Bump this version only when older snapshots cannot be interpreted with the YSON layout below.
    // The version is stored in the blob header; snapshots with other versions are skipped.
    static constexpr ui32 YsonSchemaVersion = 1;

    NYTree::IMapNodePtr ProxyDirectory;
    ui64 ProxyDirectoryVersion;
    NYTree::IMapNodePtr DynamicConfig;
    NYTree::IMapNodePtr ClusterConnection;

    REGISTER_YSON_STRUCT(TProxyPersistentState);

    static void Register(TRegistrar registrar);

public:
    void Validate() const;
};

DEFINE_REFCOUNTED_TYPE(TProxyPersistentState)

class TPersistentStateManager
    : public TRefCounted
{
public:
    TPersistentStateManager(
        std::string path,
        NServer::TVersionedBlobStorageConfigPtr storageConfig,
        NApi::IClientPtr client,
        IInvokerPtr controlInvoker);

    TProxyPersistentStatePtr Load();
    void MarkSnapshotApplied();
    void Start();

    void UpdateDynamicConfig(NYTree::IMapNodePtr config);
    void UpdateClusterState(NApi::TClusterMeta meta, NYTree::IMapNodePtr clusterConnection);

private:
    const NApi::IClientPtr Client_;
    const IInvokerPtr ControlInvoker_;
    const std::unique_ptr<NServer::TVersionedBlobStorage> Storage_;
    const NConcurrency::TPeriodicExecutorPtr UpdateExecutor_;
    const NProfiling::TGauge LoadedGenerationGauge_;

    TProxyPersistentStatePtr State_;
    bool Dirty_ = false;
    ui64 LoadedGeneration_ = 0;

    TProxyPersistentStatePtr TryLoadSnapshot(const NServer::TStoredBlob& candidate);
    void OnUpdate();
    void MaybeSave();
};

DEFINE_REFCOUNTED_TYPE(TPersistentStateManager)

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NHttpProxy
