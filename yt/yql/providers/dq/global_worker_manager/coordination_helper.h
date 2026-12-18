#pragma once

#include "literal_requests_hard_reserve.h"

#include <contrib/ydb/library/actors/core/actorsystem.h>

#include <yql/essentials/providers/common/metrics/metrics_registry.h>
#include <yt/yql/providers/dq/global_worker_manager/service_node_resolver.h>
#include <yt/yql/providers/dq/actors/yt/resource_manager.h>
#include <yt/yql/providers/dq/config/config.pb.h>

#include <util/generic/maybe.h>
#include <util/generic/ptr.h>

namespace NYql {

struct TWorkerRuntimeData;

struct TGlobalWorkerManagerActorIdOptions {
    // Register GWM under MakeWorkerManagerActorID in addition to its dedicated id.
    // Must be false when LWM and GWM are hosted by the same actor system.
    bool RegisterLegacyActorId = true;

    // Address GWM nodes by MakeGlobalWorkerManagerActorID. Keep false until every
    // possible target has the dedicated id registered.
    bool UseGlobalActorId = false;
};

struct TGlobalWorkerManagerSchedulingOptions {
    TMaybe<size_t> TargetCapacity;
    // Explicit reserve when the uploader options do not describe the worker pool.
    TMaybe<size_t> TargetReservedSlots;
    TMaybe<TLiteralRequestsHardReserveSettings> LiteralHardReserve;
};

enum class EGwmHostAddress {
    Hostname,
    Ip,
};

class ICoordinationHelper: public TThrRefBase {
public:
    using TPtr = TIntrusivePtr<ICoordinationHelper>;

    virtual ~ICoordinationHelper() = default;

    virtual ui32 GetNodeId() = 0;
    virtual ui32 GetNodeId(
        const TMaybe<ui32> nodeId,
        const TMaybe<TString>& grpcPort,
        ui32 minNodeId,
        ui32 maxNodeId,
        const THashMap<TString, TString>& attributes) = 0;

    virtual TString GetHostname() const = 0;
    virtual TString GetIp() const = 0;

    // Use the RegisterNode IP, adding brackets for IPv6 gRPC authorities.
    // Upload-only helpers have no IP and keep the hostname for lock metadata.
    TString GetGrpcHost() const;

    virtual NActors::IActor* CreateLockOnCluster(NActors::TActorId ytWrapper, const TString& prefix, const TString& lockName, bool temporary = true) = 0;

    virtual NActors::IActor* CreateLock(const TString& lockName, bool temporary = true) = 0;

    virtual NActors::IActor* CreateServiceNodePinger(
        const IServiceNodeResolver::TPtr& ptr,
        const TResourceManagerOptions& rmOptions,
        const THashMap<TString, TString>& attributes = {}) = 0;

    virtual void StartRegistrator(NActors::TActorSystem* actorSystem) = 0;

    // Use this overload when the uploader options describe the full worker pool.
    void StartGlobalWorker(
        NActors::TActorSystem* actorSystem,
        const TVector<TResourceManagerOptions>& resourceUploaderOptions,
        IMetricsRegistryPtr metricsRegistry);

    // An absent target preserves manual pools with unknown size; zero is a known empty pool.
    virtual void StartGlobalWorker(
        NActors::TActorSystem* actorSystem,
        const TVector<TResourceManagerOptions>& resourceUploaderOptions,
        IMetricsRegistryPtr metricsRegistry,
        TGlobalWorkerManagerSchedulingOptions schedulingOptions) = 0;

    virtual void StartCleaner(NActors::TActorSystem* actorSystem, const TMaybe<TString>& role) = 0;

    virtual IServiceNodeResolver::TPtr CreateServiceNodeResolver(
        NActors::TActorSystem* actorSystem, const TVector<TString>& hostPortPairs) = 0;

    virtual const NProto::TDqConfig::TYtCoordinator& GetConfig() = 0;

    virtual NActors::TActorId GetWrapper(NActors::TActorSystem* actorSystem) = 0;

    virtual NActors::TActorId GetWrapper() = 0;

    virtual NActors::TActorId GetWrapper(NActors::TActorSystem* actorSystem, const TString& proxyAddress, const TString& user, const TString& token, const TString& jobProxySocketPath = {}) = 0;

    virtual TWorkerRuntimeData* GetRuntimeData() = 0;

    virtual void Stop(NActors::TActorSystem* actorSystem) = 0;

    virtual TString GetRevision() = 0;
};

ICoordinationHelper::TPtr CreateCoordiantionHelper(
    const NProto::TDqConfig::TYtCoordinator& config,
    const NProto::TDqConfig::TScheduler& schedulerConfig,
    const TString& role,
    ui16 interconnectPort,
    const TString& host,
    const TString& ip,
    TGlobalWorkerManagerActorIdOptions actorIdOptions = {},
    EGwmHostAddress gwmHostAddress = EGwmHostAddress::Hostname);

// YT clients and upload locks only. No YtCoordinator config or worker node ID
// is required; each request supplies the selected backend's credentials/prefix.
ICoordinationHelper::TPtr CreateUploadCoordinationHelper(const TString& hostName);

} // namespace NYql
