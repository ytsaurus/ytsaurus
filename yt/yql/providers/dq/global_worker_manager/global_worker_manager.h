#pragma once

#include "coordination_helper.h"

#include <yt/yql/providers/dq/actors/yt/resource_manager.h>

#include <yt/yql/providers/dq/worker_manager/interface/worker_info.h>

#include <contrib/ydb/library/actors/core/events.h>

#include <contrib/ydb/library/yql/providers/dq/actors/events.h>

#include <contrib/ydb/library/yql/providers/dq/worker_manager/interface/events.h>

#include <yql/essentials/providers/common/metrics/metrics_registry.h>

namespace NYql {

size_t ComputeTargetCapacity(const TVector<TResourceManagerOptions>& resourceUploaderOptions);

NActors::IActor* CreateGlobalWorkerManager(
        const ICoordinationHelper::TPtr& coordinator,
        const TVector<TResourceManagerOptions>& resourceUploaderOptions,
        IMetricsRegistryPtr metricsRegistry,
        const NProto::TDqConfig::TScheduler& schedulerConfig,
        TDuration scheduleInterval = TDuration::MilliSeconds(100),
        TGlobalWorkerManagerActorIdOptions actorIdOptions = {},
        TGlobalWorkerManagerSchedulingOptions schedulingOptions = {});

} // namespace NYql
