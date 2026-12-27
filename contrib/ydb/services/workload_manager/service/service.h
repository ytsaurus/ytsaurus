#pragma once

#include <contrib/ydb/core/resource_pools/resource_pool_settings.h>

#include <contrib/ydb/library/actors/core/actor.h>
#include <contrib/ydb/services/workload_manager/common/service_id.h>

#include <library/cpp/monlib/dynamic_counters/counters.h>

namespace NKikimr::NWorkloadManager {

NMonitoring::TDynamicCounterPtr GetWorkloadManagerCounters(NMonitoring::TDynamicCounterPtr rootCounters);

NActors::IActor* CreateService(NMonitoring::TDynamicCounterPtr counters);

}   // namespace NKikimr::NWorkloadManager
