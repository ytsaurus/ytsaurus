#pragma once

#include <yt/yt/core/ytree/yson_struct.h>

#include <contrib/ydb/library/actors/core/actorsystem.h>
#include <yql/essentials/core/file_storage/file_storage.h>
#include <yt/yql/providers/dq/global_worker_manager/coordination_helper.h>
#include <yt/yql/providers/dq/config/config.pb.h>
#include <yt/yql/providers/dq/service/service_node.h>
#include <yql/essentials/providers/common/metrics/metrics_registry.h>

#include <yt/yt/library/profiling/sensor.h>

#include <library/cpp/yt/yson_string/string.h>
#include <library/cpp/yt/memory/ref_counted.h>

namespace NYT::NYqlPlugin {

using namespace NYson;
using namespace NYql;

////////////////////////////////////////////////////////////////////////////////

struct TDqManagerConfig
    : public NYTree::TYsonStruct
{
    ui16 InterconnectPort;
    ui16 GrpcPort;
    ui32 ActorThreads;
    bool UseIPv4;

    std::vector<NYTree::INodePtr> YtBackends;

    NYTree::INodePtr YtCoordinator;
    NYTree::INodePtr Scheduler;
    NYTree::INodePtr ICSettings;
    NYTree::INodePtr AddressResolver;

    bool EnableCliqueWarmup;

    TMap<TString, TString> UdfsWithMd5; // autofilled by yql_plugin
    NYql::TFileStoragePtr FileStorage; // autofilled by yql_plugin

    REGISTER_YSON_STRUCT(TDqManagerConfig);

    static void Register(TRegistrar registrar);
};

////////////////////////////////////////////////////////////////////////////////

DECLARE_REFCOUNTED_STRUCT(TDqManagerConfig)
DEFINE_REFCOUNTED_TYPE(TDqManagerConfig)

////////////////////////////////////////////////////////////////////////////////

class TDqManager
    : public TRefCounted
{
public:
    TDqManager(const TDqManagerConfigPtr& config, const NProfiling::TProfiler& profiler);
    void Start();

    NYql::TFileLinkPtr GetVanillaJobLite() const;
    NActors::TActorSystem* GetActorSystem() const;
    const ICoordinationHelper::TPtr& GetCoordinator() const;
    const std::vector<NYql::NProto::TDqConfig::TYtBackend>& GetYtBackends() const;

private:
    const NProfiling::TProfiler Profiler_;

    TDqManagerConfigPtr Config_;
    std::vector<NYql::NProto::TDqConfig::TYtBackend> YtBackends_;
    NYql::TFileLinkPtr VanillaJobLite_;
    NYql::TFileLinkPtr StrippedVanillaJobLite_;

    NActors::TActorSystem* ActorSystem_ = nullptr;
    ICoordinationHelper::TPtr Coordinator_;
    THolder<TServiceNode> ServiceNode_;
    IMetricsRegistryPtr MetricsRegistry_;
    NProfiling::ISensorProducerPtr MetricsProducer_;
    NActors::IActor* StatsCollector_ = nullptr;
};

////////////////////////////////////////////////////////////////////////////////

DECLARE_REFCOUNTED_CLASS(TDqManager)
DEFINE_REFCOUNTED_TYPE(TDqManager)

///////////////////////////////////////////

} // namespace NYT::NYqlPlugin
