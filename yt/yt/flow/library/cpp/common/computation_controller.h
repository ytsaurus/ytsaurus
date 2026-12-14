#pragma once

#include "public.h"

#include "controller_lifecycle.h"
#include "state.h"

#include <yt/yt/flow/library/cpp/misc/reconfigurable.h>
#include <yt/yt/flow/library/cpp/status_profiler/public.h>

#include <yt/yt/client/api/public.h>
#include <yt/yt/client/cache/cache.h>
#include <yt/yt/client/ypath/rich.h>

#include <yt/yt/core/actions/cancelable_context.h>

#include <yt/yt/core/logging/log.h>

namespace NYT::NFlow {

////////////////////////////////////////////////////////////////////////////////

struct TComputationControllerContextBase
{
    TComputationSpecPtr ComputationSpec;
    NClient::NCache::IClientsCachePtr ClientsCache;
    NYPath::TRichYPath PipelinePath;
    TComputationId ComputationId;
    ITimeProviderPtr TimeProvider;
    NProfiling::TProfiler Profiler;
    IStatusProfilerPtr StatusProfiler;
    NLogging::TLogger Logger;
    // Public controller logger with extra tags.
    NLogging::TLogger PublicLogger;
    IInvokerPtr Invoker;
    THashMap<TResourceId, IResourcePtr> StaticResources;

    NApi::IClientPtr GetClient() const;

    IResourcePtr GetStaticResource(const char resourceId[]);
    IResourcePtr GetStaticResource(const TResourceId& resourceId);
};

struct TComputationControllerContext
    : public TRefCounted
    , public TComputationControllerContextBase
{
    IVersionProviderPtr VersionProvider;
};

DEFINE_REFCOUNTED_TYPE(TComputationControllerContext);

////////////////////////////////////////////////////////////////////////////////

struct TDynamicComputationControllerContextBase
{
    TDynamicComputationSpecPtr DynamicComputationSpec;
};

struct TDynamicComputationControllerContext
    : public TRefCounted
    , public TDynamicComputationControllerContextBase
{
};

DEFINE_REFCOUNTED_TYPE(TDynamicComputationControllerContext);

////////////////////////////////////////////////////////////////////////////////

struct IComputationController
    : public IControllerLifecycle
    , public virtual TReconfigurable<TDynamicComputationControllerContext>
{
private:
    struct TParametersBase
        : public virtual NYTree::TYsonStruct
    {
        REGISTER_YSON_STRUCT(TParametersBase);

        static void Register(TRegistrar registrar);
    };

    struct TDynamicParametersBase
        : public virtual NYTree::TYsonStruct
    {
        double WeightMultiplier{};
        double InterruptingWeightMultiplier{};

        REGISTER_YSON_STRUCT(TDynamicParametersBase);

        static void Register(TRegistrar registrar);
    };

public:
    using TPartitionStatuses = std::vector<std::pair<TPartitionPtr, TComputationPartitionStatusPtr>>;

    // Provide TParameter[Ptr] and TDynamicParameter[Ptr] aliases. They are types of specs `Parameters` fields.
    // These types are used in computation controller registration for future parsing. They may be shadowed by macroses
    // YT_FLOW_EXTEND_PARAMETERS and YT_FLOW_EXTEND_DYNAMIC_PARAMETERS in derived types.
    YT_FLOW_REGISTER_PARAMETERS(TParametersBase);
    YT_FLOW_REGISTER_DYNAMIC_PARAMETERS(TDynamicParametersBase);

    virtual void Init(IInitContextPtr initContext) = 0;
    virtual void Sync() = 0;
    virtual void Commit() = 0;

    //! Receives fresh partition reports from current jobs running the current execution spec.
    virtual void UpdatePartitionStatuses(const TPartitionStatuses& statuses) = 0;

    //! Returns custom worker settings for |partitions|, including partitions awaiting their first job. Omitted IDs use defaults.
    //! Returned maps are immutable snapshots.
    virtual THashMap<TPartitionId, NYTree::IMapNodePtr> BuildDynamicPartitionSpec(
        const std::vector<TPartitionPtr>& partitions) const = 0;

    virtual void UpdateWatermarkState(TWatermarkStatePtr watermarkState) = 0;
};

DEFINE_REFCOUNTED_TYPE(IComputationController);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow
